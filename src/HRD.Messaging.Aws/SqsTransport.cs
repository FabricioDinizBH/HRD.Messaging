using System.Text.Json;
using Amazon.SQS;
using Amazon.SQS.Model;
using Amazon.SimpleNotificationService;
using Microsoft.Extensions.Logging;

namespace HRD.Messaging.Aws;

/// <summary>Standard SQS only. Destination values are queue URLs, not queue names or ARNs.</summary>
public sealed class SqsTransport : IMessageTransport
{
    private readonly IAmazonSQS _client;
    private readonly int _visibilityTimeoutSeconds;
    private readonly int _waitTimeSeconds;
    private readonly ILogger? _logger;

    public SqsTransport(IAmazonSQS client, int visibilityTimeoutSeconds = 180, int waitTimeSeconds = 20, ILogger? logger = null)
    {
        ArgumentNullException.ThrowIfNull(client);
        if (visibilityTimeoutSeconds is < 1 or > 43200)
            throw new ArgumentOutOfRangeException(nameof(visibilityTimeoutSeconds));
        if (waitTimeSeconds is < 0 or > 20)
            throw new ArgumentOutOfRangeException(nameof(waitTimeSeconds));
        _client = client;
        _visibilityTimeoutSeconds = visibilityTimeoutSeconds;
        _waitTimeSeconds = waitTimeSeconds;
        _logger = logger;
    }

    public async Task PublishAsync(string destination, string body, string? key, CancellationToken ct)
    {
        RejectFifo(destination);
        await _client.SendMessageAsync(new SendMessageRequest { QueueUrl = destination, MessageBody = body }, ct);
    }

    public async Task PublishRetryAsync(RouteOptions route, MessageEnvelope message, CancellationToken ct)
    {
        route.Validate();
        RejectFifo(route.Hospital);
        await _client.SendMessageAsync(new SendMessageRequest
        {
            QueueUrl = route.Hospital,
            MessageBody = Wire.Serialize(message),
            DelaySeconds = route.DelaySeconds
        }, ct);
    }

    public Task ConsumeMainAsync(RouteOptions route, Func<string, CancellationToken, Task> process, CancellationToken ct) =>
        ConsumeAsync(route.Main, process, ct);

    public Task RunHospitalAsync(RouteOptions route, CancellationToken ct) =>
        ConsumeAsync(route.Hospital, async (body, token) =>
        {
            MessageEnvelope envelope;
            try { envelope = Wire.Parse(body); }
            catch (JsonException)
            {
                await PublishAsync(route.DeadLetter, Wire.Serialize(new DeadLetterRecord(
                    "InvalidHospitalEnvelope", DateTimeOffset.UtcNow, RawBody: body)), null, token);
                return;
            }

            var remaining = (envelope.NotBeforeUtc ?? DateTimeOffset.UtcNow) - DateTimeOffset.UtcNow;
            if (remaining > TimeSpan.FromSeconds(route.DelaySeconds + 5))
            {
                await PublishAsync(route.DeadLetter, Wire.Serialize(new DeadLetterRecord(
                    "RetryScheduleOutOfRange", DateTimeOffset.UtcNow, envelope)), envelope.PartitionKey ?? envelope.MessageId, token);
                return;
            }
            if (remaining > TimeSpan.Zero) await Task.Delay(remaining, token);
            await PublishAsync(route.Main, body, envelope.PartitionKey ?? envelope.MessageId, token);
        }, ct);

    public async Task EnsureQueuesAsync(RouteOptions route, CancellationToken ct)
    {
        route.Validate();
        foreach (var queue in new[] { route.Main, route.Hospital, route.DeadLetter })
        {
            RejectFifo(queue);
            if (!Uri.TryCreate(queue, UriKind.Absolute, out var uri) || uri.Scheme is not ("http" or "https"))
                throw new TopologyValidationException($"SQS destination '{queue}' must be an absolute queue URL.");
            try
            {
                await _client.GetQueueAttributesAsync(new GetQueueAttributesRequest
                {
                    QueueUrl = queue,
                    AttributeNames = ["QueueArn"]
                }, ct);
            }
            catch (Exception ex) when (ex is not OperationCanceledException and not TopologyValidationException)
            {
                throw new TopologyValidationException($"SQS queue '{queue}' is not available.", ex);
            }
        }
    }

    public ValueTask DisposeAsync() => ValueTask.CompletedTask;

    private async Task ConsumeAsync(string queueUrl, Func<string, CancellationToken, Task> process, CancellationToken ct)
    {
        RejectFifo(queueUrl);
        while (!ct.IsCancellationRequested)
        {
            ReceiveMessageResponse response;
            try
            {
                response = await _client.ReceiveMessageAsync(new ReceiveMessageRequest
                {
                    QueueUrl = queueUrl,
                    MaxNumberOfMessages = 1,
                    WaitTimeSeconds = _waitTimeSeconds,
                    VisibilityTimeout = _visibilityTimeoutSeconds
                }, ct);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                break;
            }

            foreach (var message in response.Messages ?? [])
                await DispatchAsync(queueUrl, message, process, ct);
        }
    }

    private async Task DispatchAsync(string queueUrl, Message message, Func<string, CancellationToken, Task> process, CancellationToken ct)
    {
        using var processing = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var renewal = RenewVisibilityAsync(queueUrl, message.ReceiptHandle, processing);
        var acknowledged = false;
        try
        {
            await process(message.Body, processing.Token);
            if (renewal.IsFaulted || ct.IsCancellationRequested) return;
            await _client.DeleteMessageAsync(queueUrl, message.ReceiptHandle, ct);
            acknowledged = true;
        }
        catch (InboxBusyException)
        {
            _logger?.LogDebug("SQS delivery on {Queue} is waiting for an inbox lease.", queueUrl);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (OperationCanceledException) when (processing.IsCancellationRequested)
        {
            _logger?.LogWarning("SQS visibility renewal stopped. The delivery on {Queue} was not deleted.", queueUrl);
        }
        catch (Exception ex)
        {
            _logger?.LogWarning(ex, "SQS delivery on {Queue} was not deleted and will become visible again.", queueUrl);
        }
        finally
        {
            await processing.CancelAsync();
            try { await renewal; }
            catch (Exception ex)
            {
                if (acknowledged)
                    _logger?.LogDebug(ex, "SQS visibility renewal ended after the delivery was deleted.");
            }
        }
    }

    private async Task RenewVisibilityAsync(string queueUrl, string receipt, CancellationTokenSource processing)
    {
        var interval = TimeSpan.FromSeconds(Math.Max(1, _visibilityTimeoutSeconds / 3));
        try
        {
            while (!processing.IsCancellationRequested)
            {
                await Task.Delay(interval, processing.Token);
                await _client.ChangeMessageVisibilityAsync(new ChangeMessageVisibilityRequest
                {
                    QueueUrl = queueUrl,
                    ReceiptHandle = receipt,
                    VisibilityTimeout = _visibilityTimeoutSeconds
                }, processing.Token);
            }
        }
        catch (OperationCanceledException) when (processing.IsCancellationRequested)
        {
        }
        catch
        {
            await processing.CancelAsync();
            throw;
        }
    }

    private static void RejectFifo(string queueUrl)
    {
        if (queueUrl.EndsWith(".fifo", StringComparison.OrdinalIgnoreCase))
            throw new NotSupportedException("SQS FIFO queues are not supported. Use Standard queues.");
    }
}

/// <summary>
/// Fan-out publisher. Subscriptions must use RawMessageDelivery=true.
/// Retries are published to SQS, never back to the topic.
/// </summary>
public sealed class SnsPublisher(IAmazonSimpleNotificationService client)
{
    public async Task PublishAsync<T>(string topicArn, T payload, string? messageId = null,
        string? correlationId = null, string? partitionKey = null, string? messageType = null, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(topicArn);
        var envelope = MessageEnvelope.Create(payload, messageId, correlationId, partitionKey, messageType);
        await client.PublishAsync(new Amazon.SimpleNotificationService.Model.PublishRequest
        {
            TopicArn = topicArn,
            Message = Wire.Serialize(envelope)
        }, ct);
    }
}
