using System.Text.Json;

namespace HRD.Messaging;

public sealed class MessageProcessor<T>(
    RouteOptions route, IMessageTransport transport, IInboxStore inbox, IMessageHandler<T> handler,
    TimeProvider? clock = null, IFailureClassifier? failures = null)
{
    private readonly TimeProvider _clock = clock ?? TimeProvider.System;
    private readonly IFailureClassifier _failures = failures ?? new DefaultFailureClassifier();

    // No ACK here. Only the adapter acknowledges after this method returns successfully.
    public async Task ProcessAsync(string raw, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        route.Validate();
        var decoded = await ReadAsync(raw, ct);
        if (decoded is null) return;

        var (envelope, payload) = decoded.Value;
        var claim = await inbox.ClaimAsync(route.ConsumerName, envelope.MessageId,
            TimeSpan.FromSeconds(route.InboxLeaseSeconds), ct);
        if (claim.Status == InboxStatus.Completed) return;
        if (claim.Status != InboxStatus.Acquired || string.IsNullOrEmpty(claim.Token))
            throw new InboxBusyException("Concurrent delivery has an active inbox claim.");

        var token = claim.Token;
        Exception? businessFailure = null;
        try
        {
            await handler.HandleAsync(payload, envelope, ct);
            ct.ThrowIfCancellationRequested();
        }
        catch (InboxLeaseLostException)
        {
            throw;
        }
        catch (Exception ex) when (PropagateWithoutConsumingAttempt(ex, ct))
        {
            // Cancellation and infrastructure failures keep the original attempt.
            // Releasing the claim lets a redelivery retry immediately instead of waiting out the lease.
            await ReleaseQuietlyAsync(envelope.MessageId, token);
            throw;
        }
        catch (Exception ex)
        {
            businessFailure = ex;
        }

        if (businessFailure is null)
        {
            try
            {
                await inbox.CompleteAsync(route.ConsumerName, envelope.MessageId, token, ct);
            }
            catch (InboxLeaseLostException)
            {
                throw;
            }
            catch
            {
                await ReleaseQuietlyAsync(envelope.MessageId, token);
                throw;
            }
            return;
        }

        try
        {
            await TransferFailureAsync(envelope, businessFailure, ct);
        }
        catch
        {
            // The broker did not confirm the transfer, so this attempt is not consumed.
            await ReleaseQuietlyAsync(envelope.MessageId, token);
            throw;
        }

        try
        {
            await inbox.ReleaseAsync(route.ConsumerName, envelope.MessageId, token, ct);
        }
        catch (InboxLeaseLostException)
        {
            // The transfer is already confirmed, so the source may be acknowledged.
            // A stolen lease can duplicate the transfer; it does not drop the message.
        }
    }

    private bool PropagateWithoutConsumingAttempt(Exception exception, CancellationToken ct) =>
        exception is OperationCanceledException && ct.IsCancellationRequested
        || _failures.Classify(exception) == FailureKind.Infrastructure;

    private async Task<(MessageEnvelope Envelope, T Payload)?> ReadAsync(string raw, CancellationToken ct)
    {
        try
        {
            var envelope = Wire.Parse(raw);
            var expected = route.MessageType ?? typeof(T).FullName ?? typeof(T).Name;
            if (envelope.MessageType != expected)
                throw new JsonException("Unexpected message type.");
            if (envelope.Attempt > route.MaxAttempts)
                throw new JsonException("Attempt exceeds configured maximum.");
            if (envelope.NotBeforeUtc is { } due && due > _clock.GetUtcNow().AddSeconds(2))
                throw new InboxBusyException("Delivery before retry due time.");
            var payload = envelope.Payload.Deserialize<T>(Wire.Json);
            if (payload is null) throw new JsonException("Null payload.");
            return (envelope, payload);
        }
        catch (InboxBusyException)
        {
            throw;
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception)
        {
            await SendDeadLetterAsync(new DeadLetterRecord("InvalidEnvelopeOrPayload", _clock.GetUtcNow(), RawBody: raw), null, ct);
            return null;
        }
    }

    private async Task TransferFailureAsync(MessageEnvelope envelope, Exception failure, CancellationToken ct)
    {
        // Type name only. Exception messages and stack traces can contain credentials or PII.
        var error = failure.GetType().Name;
        var permanent = failure is PermanentMessageException
            || _failures.Classify(failure) == FailureKind.Permanent
            || envelope.Attempt >= route.MaxAttempts;
        if (permanent)
        {
            await SendDeadLetterAsync(new DeadLetterRecord(error, _clock.GetUtcNow(), envelope with { LastFailure = error }),
                envelope.PartitionKey ?? envelope.MessageId, ct);
            return;
        }

        await transport.PublishRetryAsync(route, envelope with
        {
            Attempt = envelope.Attempt + 1,
            LastFailure = error,
            NotBeforeUtc = _clock.GetUtcNow().AddSeconds(route.DelaySeconds)
        }, ct);
    }

    private Task SendDeadLetterAsync(DeadLetterRecord record, string? key, CancellationToken ct) =>
        transport.PublishAsync(route.DeadLetter, Wire.Serialize(record), key, ct);

    private async Task ReleaseQuietlyAsync(string messageId, string token)
    {
        try
        {
            await inbox.ReleaseAsync(route.ConsumerName, messageId, token, CancellationToken.None);
        }
        catch (InboxLeaseLostException)
        {
        }
        catch (Exception)
        {
            // The original failure remains the one callers observe. Lease expiry recovers the row.
        }
    }
}

public static class ConsumerRunner
{
    public static async Task RunAsync<T>(RouteOptions route, IMessageTransport transport,
        IInboxStore inbox, IMessageHandler<T> handler, CancellationToken ct,
        IFailureClassifier? failures = null, TimeProvider? clock = null)
    {
        route.Validate();
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var processor = new MessageProcessor<T>(route, transport, inbox, handler, clock, failures);
        var main = transport.ConsumeMainAsync(route, processor.ProcessAsync, linked.Token);
        var hospital = transport.RunHospitalAsync(route, linked.Token);
        Exception? failure = null;
        try
        {
            var first = await Task.WhenAny(main, hospital);
            await first;
        }
        catch (Exception ex)
        {
            failure = ex;
        }
        finally
        {
            await linked.CancelAsync();
            try { await Task.WhenAll(main, hospital); }
            catch (Exception ex) { failure ??= ex; }
        }

        if (failure is null || IsCancellation(failure, ct)) return;
        throw failure;
    }

    private static bool IsCancellation(Exception exception, CancellationToken ct)
    {
        if (!ct.IsCancellationRequested) return false;
        if (exception is OperationCanceledException) return true;
        return exception is AggregateException aggregate
            && aggregate.InnerExceptions.All(item => item is OperationCanceledException);
    }
}
