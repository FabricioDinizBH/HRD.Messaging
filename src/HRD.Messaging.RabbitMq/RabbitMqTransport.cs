using System.Text;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitMQ.Client.Exceptions;

namespace HRD.Messaging.RabbitMq;

public sealed class RabbitMqTransport : IMessageTransport
{
    private readonly IConnection _connection;
    private readonly SemaphoreSlim _publishGate = new(1, 1);
    private readonly ushort _prefetch;
    private readonly ILogger? _logger;
    private IChannel _publisher;
    private int _disposed;

    private RabbitMqTransport(IConnection connection, IChannel publisher, ushort prefetch, ILogger? logger)
    {
        _connection = connection;
        _publisher = publisher;
        _prefetch = prefetch;
        _logger = logger;
        _connection.RecoverySucceededAsync += OnRecoveredAsync;
    }

    public static Task<RabbitMqTransport> ConnectAsync(ConnectionFactory factory, CancellationToken ct) =>
        ConnectAsync(factory, prefetchCount: 1, logger: null, ct);

    public static async Task<RabbitMqTransport> ConnectAsync(ConnectionFactory factory, ushort prefetchCount,
        ILogger? logger, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(factory);
        if (prefetchCount < 1) throw new ArgumentOutOfRangeException(nameof(prefetchCount));
        factory.AutomaticRecoveryEnabled = true;
        var connection = await factory.CreateConnectionAsync(ct);
        try
        {
            var publisher = await OpenPublisherAsync(connection, ct);
            return new RabbitMqTransport(connection, publisher, prefetchCount, logger);
        }
        catch
        {
            await connection.DisposeAsync();
            throw;
        }
    }

    public async Task PublishAsync(string destination, string body, string? key, CancellationToken ct)
    {
        var payload = Encoding.UTF8.GetBytes(body);
        await _publishGate.WaitAsync(ct);
        try
        {
            if (!_publisher.IsOpen)
                await ReplacePublisherAsync(ct);
            var properties = new BasicProperties
            {
                Persistent = true,
                ContentType = "application/json"
            };
            if (!string.IsNullOrWhiteSpace(key)) properties.MessageId = key;
            // mandatory + publisher confirms: the call completes only after the broker acks the publish.
            await _publisher.BasicPublishAsync("", destination, mandatory: true, basicProperties: properties,
                body: payload, cancellationToken: ct);
        }
        finally
        {
            _publishGate.Release();
        }
    }

    public Task PublishRetryAsync(RouteOptions route, MessageEnvelope message, CancellationToken ct) =>
        PublishAsync(route.Hospital, Wire.Serialize(message), message.PartitionKey ?? message.MessageId, ct);

    public async Task ConsumeMainAsync(RouteOptions route, Func<string, CancellationToken, Task> process, CancellationToken ct)
    {
        await using var channel = await _connection.CreateChannelAsync(cancellationToken: ct);
        await channel.BasicQosAsync(0, _prefetch, false, ct);
        var failed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var closing = false;
        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += async (_, args) =>
        {
            if (failed.Task.IsCompleted || ct.IsCancellationRequested) return;
            try
            {
                await process(Encoding.UTF8.GetString(args.Body.Span), ct);
                if (ct.IsCancellationRequested) return;
                await channel.BasicAckAsync(args.DeliveryTag, false, CancellationToken.None);
            }
            catch (InboxBusyException)
            {
                _logger?.LogDebug("RabbitMQ delivery on {Queue} is waiting for an inbox lease.", route.Main);
                try { await Task.Delay(TimeSpan.FromSeconds(1), ct); }
                catch (OperationCanceledException) { }
                try { await channel.BasicNackAsync(args.DeliveryTag, false, true, CancellationToken.None); }
                catch (Exception ex) when (ex is AlreadyClosedException or ObjectDisposedException) { }
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
            }
            catch (Exception ex)
            {
                // Leave the delivery unacked. Closing the channel requeues it.
                failed.TrySetException(ex);
            }
        };
        channel.ChannelShutdownAsync += (_, args) =>
        {
            if (!closing && !ct.IsCancellationRequested)
                failed.TrySetException(new InvalidOperationException($"RabbitMQ consumer channel closed: {args.ReplyText}"));
            return Task.CompletedTask;
        };

        var tag = await channel.BasicConsumeAsync(route.Main, autoAck: false, consumer: consumer, cancellationToken: ct);
        try
        {
            await failed.Task.WaitAsync(ct);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            closing = true;
            try { await channel.BasicCancelAsync(tag); }
            catch (Exception ex) when (ex is AlreadyClosedException or ObjectDisposedException or OperationCanceledException) { }
        }
        finally
        {
            closing = true;
        }
    }

    public Task RunHospitalAsync(RouteOptions route, CancellationToken ct) => Task.Delay(Timeout.InfiniteTimeSpan, ct);

    public async Task EnsureQueuesAsync(RouteOptions route, CancellationToken ct)
    {
        route.Validate();
        foreach (var queue in new[] { route.Main, route.Hospital, route.DeadLetter })
        {
            try
            {
                await using var channel = await _connection.CreateChannelAsync(cancellationToken: ct);
                await channel.QueueDeclareAsync(queue, durable: false, exclusive: false, autoDelete: false,
                    arguments: null, passive: true, cancellationToken: ct);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                throw new TopologyValidationException($"RabbitMQ queue '{queue}' is not available.", ex);
            }
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 1) return;
        _connection.RecoverySucceededAsync -= OnRecoveredAsync;
        try { await _publishGate.WaitAsync(TimeSpan.FromSeconds(5)); }
        catch (ObjectDisposedException) { return; }
        try
        {
            await _publisher.DisposeAsync();
            await _connection.DisposeAsync();
        }
        finally
        {
            _publishGate.Release();
            _publishGate.Dispose();
        }
    }

    private Task OnRecoveredAsync(object sender, AsyncEventArgs args)
    {
        _logger?.LogInformation("RabbitMQ connection recovered. The publisher channel will be recreated if it is closed.");
        return Task.CompletedTask;
    }

    private async Task ReplacePublisherAsync(CancellationToken ct)
    {
        try { await _publisher.DisposeAsync(); }
        catch (Exception ex) when (ex is AlreadyClosedException or ObjectDisposedException) { }
        _publisher = await OpenPublisherAsync(_connection, ct);
    }

    private static Task<IChannel> OpenPublisherAsync(IConnection connection, CancellationToken ct) =>
        connection.CreateChannelAsync(new CreateChannelOptions(
            publisherConfirmationsEnabled: true, publisherConfirmationTrackingEnabled: true), ct);
}
