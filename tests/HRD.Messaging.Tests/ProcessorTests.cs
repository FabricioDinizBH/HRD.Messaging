using HRD.Messaging.Inbox.Sqlite;
using Xunit;

namespace HRD.Messaging.Tests;

public sealed class ProcessorTests : IDisposable
{
    private readonly string _path = Path.Combine(Path.GetTempPath(), Guid.NewGuid() + ".db");
    private readonly RouteOptions _route = new()
    {
        ConsumerName = "test-consumer", Main = "main", Hospital = "hospital", DeadLetter = "dlq",
        MessageType = "orders.order-placed.v1", MaxAttempts = 3, DelaySeconds = 30, InboxLeaseSeconds = 30
    };
    private readonly FakeTransport _transport = new();
    private readonly FakeHandler _handler = new();
    private IInboxStore Store => new SqliteInboxStore($"Data Source={_path};Pooling=False");
    private MessageProcessor<string> Processor => new(_route, _transport, Store, _handler);
    private static MessageEnvelope NewMessage(int attempt = 1) =>
        MessageEnvelope.Create("order", "event-1", messageType: "orders.order-placed.v1") with { Attempt = attempt };

    [Fact]
    public async Task Success_is_idempotent_across_store_instances()
    {
        var body = Wire.Serialize(NewMessage());
        await Processor.ProcessAsync(body, default);
        await Processor.ProcessAsync(body, default);
        Assert.Equal(1, _handler.Calls);
        Assert.Empty(_transport.Published);
    }

    [Fact]
    public async Task Transient_failure_goes_to_hospital_with_same_id_and_incremented_attempt()
    {
        _handler.Failure = new TimeoutException();
        var original = NewMessage() with { CorrelationId = "corr-1", PartitionKey = "customer-7" };
        await Processor.ProcessAsync(Wire.Serialize(original), default);
        var published = Assert.Single(_transport.Published);
        Assert.Equal(_route.Hospital, published.Destination);
        Assert.Equal("customer-7", published.Key);
        var retry = Wire.Parse(published.Body);
        Assert.Equal("event-1", retry.MessageId);
        Assert.Equal(2, retry.Attempt);
        Assert.Equal("corr-1", retry.CorrelationId);
        Assert.Equal("customer-7", retry.PartitionKey);
        Assert.Equal(nameof(TimeoutException), retry.LastFailure);
        Assert.NotNull(retry.NotBeforeUtc);
        Assert.DoesNotContain("TimeoutException:", published.Body, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Attempt_before_the_maximum_is_retried()
    {
        _handler.Failure = new TimeoutException();
        await Processor.ProcessAsync(Wire.Serialize(NewMessage(2)), default);
        var retry = Wire.Parse(Assert.Single(_transport.Published).Body);
        Assert.Equal(_route.Hospital, _transport.Published[0].Destination);
        Assert.Equal(3, retry.Attempt);
    }

    [Fact]
    public async Task Last_attempt_goes_directly_to_dlq()
    {
        _handler.Failure = new TimeoutException();
        await Processor.ProcessAsync(Wire.Serialize(NewMessage(3)), default);
        Assert.Equal(_route.DeadLetter, Assert.Single(_transport.Published).Destination);
    }

    [Fact]
    public async Task Permanent_failure_does_not_retry()
    {
        _handler.Failure = new PermanentMessageException("token=super-secret");
        await Processor.ProcessAsync(Wire.Serialize(NewMessage()), default);
        var published = Assert.Single(_transport.Published);
        Assert.Equal(_route.DeadLetter, published.Destination);
        Assert.Contains(nameof(PermanentMessageException), published.Body, StringComparison.Ordinal);
        Assert.DoesNotContain("super-secret", published.Body, StringComparison.Ordinal);
        var record = System.Text.Json.JsonSerializer.Deserialize<DeadLetterRecord>(published.Body, Wire.Json);
        Assert.NotNull(record);
        Assert.Equal("event-1", record.Message?.MessageId);
    }

    [Fact]
    public async Task Custom_classifier_can_treat_a_failure_as_permanent()
    {
        var processor = new MessageProcessor<string>(_route, _transport, Store, _handler, failures: new AlwaysPermanent());
        _handler.Failure = new InvalidOperationException();
        await processor.ProcessAsync(Wire.Serialize(NewMessage()), default);
        Assert.Equal(_route.DeadLetter, Assert.Single(_transport.Published).Destination);
    }

    [Fact]
    public async Task Poison_payload_is_quarantined_without_invoking_handler()
    {
        await Processor.ProcessAsync("not-json", default);
        Assert.Equal(_route.DeadLetter, Assert.Single(_transport.Published).Destination);
        Assert.Equal(0, _handler.Calls);
    }

    [Theory]
    [InlineData("""{"schemaVersion":2,"messageId":"event-1","messageType":"orders.order-placed.v1","payload":"order","attempt":1}""")]
    [InlineData("""{"schemaVersion":1,"messageId":"","messageType":"orders.order-placed.v1","payload":"order","attempt":1}""")]
    [InlineData("""{"schemaVersion":1,"messageId":"event-1","messageType":"orders.order-placed.v1","payload":null,"attempt":1}""")]
    [InlineData("""{"schemaVersion":1,"messageId":"event-1","messageType":"other","payload":"order","attempt":1}""")]
    [InlineData("""{"schemaVersion":1,"messageId":"event-1","messageType":"orders.order-placed.v1","payload":"order","attempt":9}""")]
    public async Task Invalid_envelope_is_dead_lettered(string body)
    {
        await Processor.ProcessAsync(body, default);
        Assert.Equal(_route.DeadLetter, Assert.Single(_transport.Published).Destination);
        Assert.Equal(0, _handler.Calls);
    }

    [Fact]
    public async Task Early_retry_delivery_is_not_acknowledged_as_success()
    {
        var clock = new FixedTimeProvider { UtcNow = new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero) };
        var processor = new MessageProcessor<string>(_route, _transport, Store, _handler, clock);
        var early = NewMessage() with { NotBeforeUtc = clock.UtcNow.AddMinutes(5) };
        await Assert.ThrowsAsync<InboxBusyException>(() => processor.ProcessAsync(Wire.Serialize(early), default));
        Assert.Empty(_transport.Published);
        Assert.Equal(0, _handler.Calls);
    }

    [Fact]
    public async Task Publish_failure_propagates_so_adapter_cannot_ack()
    {
        _handler.Failure = new TimeoutException();
        _transport.FailPublish = true;
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            Processor.ProcessAsync(Wire.Serialize(NewMessage()), default));
        Assert.Empty(_transport.Published);
    }

    [Fact]
    public async Task Publish_failure_does_not_consume_the_attempt_and_releases_the_claim()
    {
        _handler.Failure = new TimeoutException();
        _transport.FailPublish = true;
        await Assert.ThrowsAsync<InvalidOperationException>(() => Processor.ProcessAsync(Wire.Serialize(NewMessage()), default));
        _transport.FailPublish = false;
        _handler.Failure = null;
        await Processor.ProcessAsync(Wire.Serialize(NewMessage()), default);
        Assert.Equal(2, _handler.Calls);
        Assert.Empty(_transport.Published);
        var completed = await Store.ClaimAsync(_route.ConsumerName, "event-1", TimeSpan.FromMinutes(1), default);
        Assert.Equal(InboxStatus.Completed, completed.Status);
    }

    [Fact]
    public async Task Infrastructure_failure_does_not_publish_or_consume_an_attempt()
    {
        _handler.Failure = new InfrastructureException("database unavailable");
        await Assert.ThrowsAsync<InfrastructureException>(() => Processor.ProcessAsync(Wire.Serialize(NewMessage()), default));
        Assert.Empty(_transport.Published);
        var claim = await Store.ClaimAsync(_route.ConsumerName, "event-1", TimeSpan.FromMinutes(1), default);
        Assert.Equal(InboxStatus.Acquired, claim.Status);
    }

    [Fact]
    public async Task Active_inbox_lease_is_not_a_completed_message()
    {
        var claim = await Store.ClaimAsync(_route.ConsumerName, "event-1", TimeSpan.FromMinutes(1), default);
        Assert.Equal(InboxStatus.Acquired, claim.Status);
        await Assert.ThrowsAsync<InboxBusyException>(() => Processor.ProcessAsync(Wire.Serialize(NewMessage()), default));
        Assert.Equal(0, _handler.Calls);
    }

    [Fact]
    public async Task Concurrent_delivery_allows_only_one_handler()
    {
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        _handler.OnHandle = (_, _, _) =>
        {
            entered.TrySetResult();
            return release.Task;
        };
        var body = Wire.Serialize(NewMessage());
        var first = Processor.ProcessAsync(body, default);
        await entered.Task;
        var second = Processor.ProcessAsync(body, default);
        var busy = await Assert.ThrowsAsync<InboxBusyException>(() => second);
        Assert.NotNull(busy);
        release.TrySetResult();
        await first;
        Assert.Equal(1, _handler.Calls);
    }

    [Fact]
    public async Task Recovery_can_process_again_after_failed_attempt()
    {
        _handler.Failure = new TimeoutException();
        await Processor.ProcessAsync(Wire.Serialize(NewMessage()), default);
        _handler.Failure = null;
        var retry = Wire.Parse(Assert.Single(_transport.Published).Body) with { NotBeforeUtc = null };
        await Processor.ProcessAsync(Wire.Serialize(retry), default);
        Assert.Equal(2, _handler.Calls);
        var completed = await Store.ClaimAsync(_route.ConsumerName, retry.MessageId, TimeSpan.FromMinutes(1), default);
        Assert.Equal(InboxStatus.Completed, completed.Status);
    }

    [Fact]
    public async Task Cancellation_is_not_routed_to_dlq()
    {
        using var cts = new CancellationTokenSource();
        _handler.Failure = new OperationCanceledException();
        cts.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            Processor.ProcessAsync(Wire.Serialize(NewMessage()), cts.Token));
        Assert.Empty(_transport.Published);
    }

    [Fact]
    public async Task Cancellation_during_handling_releases_the_claim()
    {
        using var cts = new CancellationTokenSource();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        _handler.OnHandle = async (_, _, token) =>
        {
            entered.TrySetResult();
            await Task.Delay(Timeout.Infinite, token);
        };
        var processing = Processor.ProcessAsync(Wire.Serialize(NewMessage()), cts.Token);
        await entered.Task;
        cts.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => processing);
        Assert.Empty(_transport.Published);
        var claim = await Store.ClaimAsync(_route.ConsumerName, "event-1", TimeSpan.FromMinutes(1), default);
        Assert.Equal(InboxStatus.Acquired, claim.Status);
    }

    [Fact]
    public async Task Invalid_route_is_rejected_before_the_handler_runs()
    {
        var route = new RouteOptions { ConsumerName = "x", Main = "same", Hospital = "same", DeadLetter = "other" };
        var processor = new MessageProcessor<string>(route, _transport, Store, _handler);
        await Assert.ThrowsAsync<ArgumentException>(() => processor.ProcessAsync(Wire.Serialize(NewMessage()), default));
        Assert.Equal(0, _handler.Calls);
    }

    [Fact]
    public async Task Runner_returns_on_cancellation_and_propagates_transport_failures()
    {
        var blocking = new BlockingTransport();
        using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(200));
        await ConsumerRunner.RunAsync(_route, blocking, Store, _handler, cts.Token);

        blocking.Fail = true;
        using var running = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            ConsumerRunner.RunAsync(_route, blocking, Store, _handler, running.Token));
    }

    public void Dispose()
    {
        foreach (var suffix in new[] { "", "-wal", "-shm" })
        {
            var candidate = _path + suffix;
            if (File.Exists(candidate)) File.Delete(candidate);
        }
    }

    private sealed class AlwaysPermanent : IFailureClassifier
    {
        public FailureKind Classify(Exception exception) => FailureKind.Permanent;
    }

    private sealed class FixedTimeProvider : TimeProvider
    {
        public DateTimeOffset UtcNow { get; set; }
        public override DateTimeOffset GetUtcNow() => UtcNow;
    }

    private sealed class FakeHandler : IMessageHandler<string>
    {
        public Exception? Failure { get; set; }
        public int Calls { get; private set; }
        public Func<string, MessageEnvelope, CancellationToken, Task>? OnHandle { get; set; }
        public Task HandleAsync(string value, MessageEnvelope envelope, CancellationToken cancellationToken)
        {
            Calls++;
            if (OnHandle is not null) return OnHandle(value, envelope, cancellationToken);
            return Failure is null ? Task.CompletedTask : Task.FromException(Failure);
        }
    }

    private sealed class FakeTransport : IMessageTransport
    {
        public bool FailPublish { get; set; }
        public List<(string Destination, string Body, string? Key)> Published { get; } = [];
        public Task PublishAsync(string destination, string body, string? key, CancellationToken ct)
        {
            if (FailPublish) throw new InvalidOperationException("broker unavailable");
            Published.Add((destination, body, key));
            return Task.CompletedTask;
        }
        public Task PublishRetryAsync(RouteOptions route, MessageEnvelope message, CancellationToken ct) =>
            PublishAsync(route.Hospital, Wire.Serialize(message), message.PartitionKey ?? message.MessageId, ct);
        public Task ConsumeMainAsync(RouteOptions route, Func<string, CancellationToken, Task> process, CancellationToken ct) =>
            throw new NotSupportedException();
        public Task RunHospitalAsync(RouteOptions route, CancellationToken ct) => throw new NotSupportedException();
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class BlockingTransport : IMessageTransport
    {
        public bool Fail { get; set; }
        public Task PublishAsync(string destination, string body, string? key, CancellationToken ct) => Task.CompletedTask;
        public Task PublishRetryAsync(RouteOptions route, MessageEnvelope message, CancellationToken ct) => Task.CompletedTask;
        public Task ConsumeMainAsync(RouteOptions route, Func<string, CancellationToken, Task> process, CancellationToken ct) =>
            Fail ? Task.FromException(new InvalidOperationException("consumer failed")) : Task.Delay(Timeout.Infinite, ct);
        public Task RunHospitalAsync(RouteOptions route, CancellationToken ct) => Task.Delay(Timeout.Infinite, ct);
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}
