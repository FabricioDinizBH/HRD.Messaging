using System.Text.Json;

namespace HRD.Messaging;

public sealed record MessageEnvelope(
    string MessageId, string MessageType, JsonElement Payload,
    DateTimeOffset CreatedAtUtc, int Attempt = 1,
    string? CorrelationId = null, string? PartitionKey = null,
    DateTimeOffset? NotBeforeUtc = null, string? LastFailure = null,
    int SchemaVersion = 1)
{
    public static MessageEnvelope Create<T>(T payload, string? messageId = null,
        string? correlationId = null, string? partitionKey = null, string? messageType = null) =>
        new(messageId ?? Guid.NewGuid().ToString("N"),
            messageType ?? typeof(T).FullName ?? typeof(T).Name,
            JsonSerializer.SerializeToElement(payload, Wire.Json), DateTimeOffset.UtcNow,
            CorrelationId: correlationId, PartitionKey: partitionKey);
}

public static class Wire
{
    public static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);
    public static string Serialize<T>(T value) => JsonSerializer.Serialize(value, Json);
    public static MessageEnvelope Parse(string body)
    {
        var message = JsonSerializer.Deserialize<MessageEnvelope>(body, Json);
        if (message is null || string.IsNullOrWhiteSpace(message.MessageId) ||
            string.IsNullOrWhiteSpace(message.MessageType) || message.SchemaVersion != 1 ||
            message.Attempt < 1 || message.Payload.ValueKind == JsonValueKind.Undefined)
            throw new JsonException("Invalid message envelope.");
        return message;
    }
}

public sealed record RouteOptions
{
    public string ConsumerName { get; init; } = "";
    public string Main { get; init; } = "";
    public string? MessageType { get; init; }
    public string Hospital { get; init; } = "";
    public string DeadLetter { get; init; } = "";
    public int MaxAttempts { get; init; } = 4;
    public int DelaySeconds { get; init; } = 60;
    public int InboxLeaseSeconds { get; init; } = 300;
    public void Validate()
    {
        if (new[] { ConsumerName, Main, Hospital, DeadLetter }.Any(string.IsNullOrWhiteSpace))
            throw new ArgumentException("ConsumerName and all three destinations are required.");
        if (new[] { Main, Hospital, DeadLetter }.Distinct(StringComparer.Ordinal).Count() != 3)
            throw new ArgumentException("Destinations must be distinct.");
        if (MaxAttempts is < 1 or > 100 || DelaySeconds is < 1 or > 900 || InboxLeaseSeconds < 30)
            throw new ArgumentException("MaxAttempts 1–100, DelaySeconds 1–900 and InboxLeaseSeconds >= 30 required.");
    }
}

public sealed record DeadLetterRecord(string Reason, DateTimeOffset FailedAtUtc,
    MessageEnvelope? Message = null, string? RawBody = null);

public sealed class PermanentMessageException(string message) : Exception(message) { }
public sealed class InboxBusyException(string message) : Exception(message) { }
public sealed class InboxLeaseLostException() : Exception("Inbox lease lost.") { }

public interface IMessageHandler<T>
{
    Task HandleAsync(T message, MessageEnvelope envelope, CancellationToken cancellationToken);
}

public enum InboxStatus { Acquired, Completed, Busy }
public readonly record struct InboxClaim(InboxStatus Status, string? Token = null);

public interface IInboxStore
{
    Task<InboxClaim> ClaimAsync(string consumer, string messageId, TimeSpan lease, CancellationToken ct);
    Task CompleteAsync(string consumer, string messageId, string token, CancellationToken ct);
    Task ReleaseAsync(string consumer, string messageId, string token, CancellationToken ct);
}

/// <summary>
/// Callback success authorizes ACK, offset commit, or deletion.
/// A thrown exception MUST leave the delivery unacknowledged.
/// Infrastructure failures and cancellation are thrown; they do not authorize acknowledgement.
/// </summary>
public interface IMessageTransport : IAsyncDisposable
{
    Task PublishAsync(string destination, string body, string? key, CancellationToken ct);
    Task PublishRetryAsync(RouteOptions route, MessageEnvelope message, CancellationToken ct);
    Task ConsumeMainAsync(RouteOptions route, Func<string, CancellationToken, Task> process, CancellationToken ct);
    // RabbitMQ delays in the broker (TTL and dead-letter exchange). Kafka pauses the waiting hospital partition and keeps polling. SQS uses per-message DelaySeconds, then a hospital consumer republishes to main.
    Task RunHospitalAsync(RouteOptions route, CancellationToken ct);
}

/// <summary>Classifies handler failures. Infrastructure failures must not consume a business retry attempt.</summary>
public enum FailureKind
{
    Transient,
    Permanent,
    Infrastructure
}

public interface IFailureClassifier
{
    FailureKind Classify(Exception exception);
}

public sealed class DefaultFailureClassifier : IFailureClassifier
{
    public FailureKind Classify(Exception exception) => exception switch
    {
        PermanentMessageException => FailureKind.Permanent,
        InfrastructureException or InboxLeaseLostException or InboxBusyException => FailureKind.Infrastructure,
        _ => FailureKind.Transient
    };
}

/// <summary>A dependency outage. The source delivery stays unacknowledged and the attempt count is unchanged.</summary>
public class InfrastructureException : Exception
{
    public InfrastructureException(string message) : base(message) { }
    public InfrastructureException(string message, Exception innerException) : base(message, innerException) { }
}

public sealed class TopologyValidationException : Exception
{
    public TopologyValidationException(string message) : base(message) { }
    public TopologyValidationException(string message, Exception innerException) : base(message, innerException) { }
}

/// <summary>Supplies the shared transport for one registered provider.</summary>
public interface ITransportAccessor
{
    string ProviderName { get; }
    ValueTask<IMessageTransport> GetAsync(CancellationToken cancellationToken);
}

/// <summary>Optional startup check that destinations exist. Missing topology fails host startup.</summary>
public interface ITopologyValidator
{
    bool Enabled { get; }
    Task ValidateAsync(RouteOptions route, CancellationToken cancellationToken);
}

public interface IMessagePublisher<T>
{
    Task PublishAsync(T payload, string? messageId = null, string? correlationId = null,
        string? partitionKey = null, CancellationToken cancellationToken = default);
}

public sealed class MessagePublisher(IMessageTransport transport, RouteOptions route)
{
    public Task PublishAsync<T>(T payload, string? messageId = null, string? correlationId = null,
        string? partitionKey = null, CancellationToken ct = default)
    {
        var envelope = MessageEnvelope.Create(payload, messageId, correlationId, partitionKey, route.MessageType);
        return transport.PublishAsync(route.Main, Wire.Serialize(envelope), envelope.PartitionKey ?? envelope.MessageId, ct);
    }
}
