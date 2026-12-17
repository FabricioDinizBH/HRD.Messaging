using System.Text.Json;
using Confluent.Kafka;
using Microsoft.Extensions.Logging;

namespace HRD.Messaging.Kafka;

public sealed class KafkaTransport : IMessageTransport
{
    private readonly IProducer<string, string> _producer;
    private readonly Func<ConsumerConfig> _consumerConfig;
    private readonly string _groupId;
    private readonly string _bootstrapServers;
    private readonly ILogger? _logger;
    private int _disposed;

    public KafkaTransport(ProducerConfig producerConfig, Func<ConsumerConfig> consumerConfig, string groupId, ILogger? logger = null)
    {
        ArgumentNullException.ThrowIfNull(producerConfig);
        ArgumentNullException.ThrowIfNull(consumerConfig);
        ArgumentException.ThrowIfNullOrWhiteSpace(groupId);
        _groupId = groupId;
        _consumerConfig = consumerConfig;
        _logger = logger;
        var producer = CopyProducer(producerConfig);
        _bootstrapServers = producer.BootstrapServers
            ?? throw new ArgumentException("Kafka producer BootstrapServers is required.");
        _producer = new ProducerBuilder<string, string>(producer).Build();
    }

    public async Task PublishAsync(string destination, string body, string? key, CancellationToken ct)
    {
        var result = await _producer.ProduceAsync(destination,
            new Message<string, string> { Key = key ?? Guid.NewGuid().ToString("N"), Value = body }, ct);
        if (result.Status != PersistenceStatus.Persisted)
            throw new InvalidOperationException("Kafka did not confirm durable publication.");
    }

    public Task PublishRetryAsync(RouteOptions route, MessageEnvelope message, CancellationToken ct) =>
        PublishAsync(route.Hospital, Wire.Serialize(message), message.PartitionKey ?? message.MessageId, ct);

    public Task ConsumeMainAsync(RouteOptions route, Func<string, CancellationToken, Task> process, CancellationToken ct) =>
        ConsumeAsync(route.Main, _groupId, process, ct);

    public Task RunHospitalAsync(RouteOptions route, CancellationToken ct) =>
        PumpHospitalAsync(route, ct);

    public void EnsureTopics(RouteOptions route)
    {
        route.Validate();
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = _bootstrapServers }).Build();
        var metadata = admin.GetMetadata(TimeSpan.FromSeconds(10));
        foreach (var topic in new[] { route.Main, route.Hospital, route.DeadLetter })
        {
            var found = metadata.Topics.FirstOrDefault(item => item.Topic == topic);
            if (found is null || found.Error.IsError)
                throw new TopologyValidationException($"Kafka topic '{topic}' is not available.");
        }
    }

    public ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 1) return ValueTask.CompletedTask;
        _producer.Flush(TimeSpan.FromSeconds(10));
        _producer.Dispose();
        return ValueTask.CompletedTask;
    }

    // Not-yet-due records pause only their partition. Consume keeps being called so the
    // consumer stays in the group. A later offset on that partition is not committed first.
    private async Task PumpHospitalAsync(RouteOptions route, CancellationToken ct)
    {
        var waiting = new Dictionary<TopicPartition, DateTimeOffset>();
        using var consumer = BuildConsumer(_groupId + ".hospital", waiting);
        consumer.Subscribe(route.Hospital);
        try
        {
            while (!ct.IsCancellationRequested)
            {
                ResumeDuePartitions(consumer, waiting);
                var result = consumer.Consume(TimeSpan.FromMilliseconds(250));
                if (result is null || result.IsPartitionEOF) continue;
                var partition = result.TopicPartition;
                if (waiting.TryGetValue(partition, out var due))
                {
                    if (due > DateTimeOffset.UtcNow)
                    {
                        consumer.Seek(result.TopicPartitionOffset);
                        continue;
                    }
                    waiting.Remove(partition);
                    consumer.Resume([partition]);
                }

                if (await HoldUntilDueAsync(route, consumer, result, waiting, ct))
                    continue;
                ct.ThrowIfCancellationRequested();
                consumer.Commit(result);
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
        }
        finally
        {
            Close(consumer);
        }
    }

    private async Task<bool> HoldUntilDueAsync(RouteOptions route, IConsumer<string, string> consumer,
        ConsumeResult<string, string> result, Dictionary<TopicPartition, DateTimeOffset> waiting, CancellationToken ct)
    {
        var body = result.Message?.Value ?? "null";
        MessageEnvelope envelope;
        try { envelope = Wire.Parse(body); }
        catch (JsonException)
        {
            await PublishAsync(route.DeadLetter, Wire.Serialize(new DeadLetterRecord(
                "InvalidHospitalEnvelope", DateTimeOffset.UtcNow, RawBody: body)), null, ct);
            return false;
        }

        var due = envelope.NotBeforeUtc ?? DateTimeOffset.UtcNow;
        var remaining = due - DateTimeOffset.UtcNow;
        if (remaining > TimeSpan.FromHours(24))
        {
            await PublishAsync(route.DeadLetter, Wire.Serialize(new DeadLetterRecord(
                "RetryScheduleOutOfRange", DateTimeOffset.UtcNow, envelope)), envelope.PartitionKey ?? envelope.MessageId, ct);
            return false;
        }
        if (remaining <= TimeSpan.Zero)
        {
            await PublishAsync(route.Main, body, envelope.PartitionKey ?? envelope.MessageId, ct);
            return false;
        }

        // Rewind so a crash or revoke before the due time reads this record again.
        consumer.Pause([result.TopicPartition]);
        consumer.Seek(result.TopicPartitionOffset);
        waiting[result.TopicPartition] = due;
        return true;
    }

    private static void ResumeDuePartitions(IConsumer<string, string> consumer, Dictionary<TopicPartition, DateTimeOffset> waiting)
    {
        var due = waiting.Where(item => item.Value <= DateTimeOffset.UtcNow).Select(item => item.Key).ToArray();
        if (due.Length == 0) return;
        foreach (var partition in due) waiting.Remove(partition);
        consumer.Resume(due);
    }

    private async Task ConsumeAsync(string topic, string group, Func<string, CancellationToken, Task> process, CancellationToken ct)
    {
        using var consumer = BuildConsumer(group, null);
        consumer.Subscribe(topic);
        try
        {
            while (!ct.IsCancellationRequested)
            {
                ConsumeResult<string, string> result;
                try { result = consumer.Consume(ct); }
                catch (OperationCanceledException) when (ct.IsCancellationRequested) { break; }
                if (result is null || result.IsPartitionEOF) continue;
                var body = result.Message?.Value ?? "null";
                try
                {
                    await process(body, ct);
                }
                catch (InboxBusyException)
                {
                    consumer.Seek(result.TopicPartitionOffset);
                    try { await Task.Delay(TimeSpan.FromSeconds(1), ct); }
                    catch (OperationCanceledException) when (ct.IsCancellationRequested) { break; }
                    continue;
                }
                ct.ThrowIfCancellationRequested();
                consumer.Commit(result);
            }
        }
        finally
        {
            Close(consumer);
        }
    }

    private IConsumer<string, string> BuildConsumer(string group, Dictionary<TopicPartition, DateTimeOffset>? waiting)
    {
        var config = CopyConsumer(_consumerConfig(), group);
        var builder = new ConsumerBuilder<string, string>(config)
            .SetErrorHandler((_, error) =>
            {
                if (error.IsFatal) _logger?.LogError("Kafka consumer fatal error {Code}: {Reason}", error.Code, error.Reason);
                else _logger?.LogWarning("Kafka consumer error {Code}: {Reason}", error.Code, error.Reason);
            });
        if (waiting is not null)
        {
            builder.SetPartitionsRevokedHandler((_, partitions) =>
            {
                foreach (var partition in partitions)
                    waiting.Remove(partition.TopicPartition);
            });
        }
        return builder.Build();
    }

    private void Close(IConsumer<string, string> consumer)
    {
        try { consumer.Close(); }
        catch (Exception ex) { _logger?.LogDebug(ex, "Kafka consumer close failed."); }
    }

    private static ProducerConfig CopyProducer(ProducerConfig source)
    {
        var copy = new ProducerConfig();
        foreach (var entry in source)
            copy.Set(entry.Key, entry.Value);
        copy.EnableIdempotence = true;
        copy.Acks = Acks.All;
        copy.MaxInFlight = 5;
        copy.AllowAutoCreateTopics = false;
        if (copy.MessageSendMaxRetries is null or < 1)
            copy.MessageSendMaxRetries = int.MaxValue;
        return copy;
    }

    private static ConsumerConfig CopyConsumer(ConsumerConfig source, string groupId)
    {
        var copy = new ConsumerConfig();
        foreach (var entry in source)
            copy.Set(entry.Key, entry.Value);
        copy.GroupId = groupId;
        copy.EnableAutoCommit = false;
        copy.EnableAutoOffsetStore = false;
        copy.AllowAutoCreateTopics = false;
        copy.AutoOffsetReset ??= AutoOffsetReset.Earliest;
        copy.MaxPollIntervalMs ??= 1_200_000;
        return copy;
    }
}
