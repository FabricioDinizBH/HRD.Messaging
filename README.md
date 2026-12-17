# HRD.Messaging

[![CI](https://github.com/FabricioDinizBH/HRD.Messaging/actions/workflows/ci.yml/badge.svg)](https://github.com/FabricioDinizBH/HRD.Messaging/actions/workflows/ci.yml)
[![MIT license](https://img.shields.io/github/license/FabricioDinizBH/HRD.Messaging)](LICENSE)

HRD.Messaging is an open-source messaging library for .NET 10 and is under active development. Applications publish and consume through one envelope, one handler contract, and one inbox. RabbitMQ, Apache Kafka, and Amazon SQS keep their own acknowledgement, delay, and recovery behavior. Amazon SNS is a fan-out publisher into an SQS main queue.

**Version 0.1.0** is the initial source release. It is the current development version, and the packages are not on NuGet.org. Build them from this repository. GitHub Actions attaches the generated packages to a successful workflow run. Delivery is at-least-once when the broker is durable and every replica that consumes a route shares the inbox. Exactly-once processing is not part of this design.

There is no coverage badge. Coverage depends on the broker suites, and those results belong in the workflow artifacts.

## Architecture

```mermaid
flowchart TD
    Publisher[IMessagePublisher] --> Main[Main destination]
    Main --> Processor[MessageProcessor]
    Processor --> Inbox[IInboxStore claim]
    Inbox -->|completed| Ack[ACK, commit, or delete]
    Inbox -->|busy or early| Hold[Leave the source unacknowledged]
    Inbox -->|acquired| Handler[IMessageHandler]
    Handler -->|success| Complete[Complete the claim]
    Complete --> Ack
    Handler -->|transient, attempts remain| Hospital[Hospital]
    Handler -->|permanent or attempts exhausted| Dead[Dead letter]
    Hospital -->|confirmed transfer| Ack
    Dead -->|confirmed transfer| Ack
    Hospital --> Rabbit[RabbitMQ: queue TTL and dead-letter exchange]
    Hospital --> Kafka[Kafka: pause the waiting partition, then republish]
    Hospital --> Sqs[SQS: per-message delay, then republish]
    Rabbit --> Main
    Kafka --> Main
    Sqs --> Main
```

The processing pipeline lives in `HRD.Messaging.Core`. A provider package implements `IMessageTransport` and does not change the handler. An inbox implements `IInboxStore`. The SQLite inbox is one implementation; another database can be added by implementing the same interface and calling `AddInbox`.

| Package | Responsibility |
|---|---|
| `HRD.Messaging.Core` | Envelope, routes, publisher, processor, failure classification, dependency injection |
| `HRD.Messaging.RabbitMq` | Confirmed publish, manual ack, prefetch, connection recovery, broker-side hospital |
| `HRD.Messaging.Kafka` | Idempotent producer, manual commit, hospital consumer that pauses only the waiting partition |
| `HRD.Messaging.Aws` | SQS Standard consume and delayed retry, visibility renewal, SNS fan-out |
| `HRD.Messaging.Inbox.Sqlite` | Single-host inbox with an atomic claim keyed by consumer and message id |

Reference only the provider packages the process uses. A RabbitMQ worker does not reference the Kafka or AWS packages.

## Installation

Install the .NET 10 SDK. `global.json` selects SDK `10.0.401` and rolls forward within the 10.0 feature band.

```bash
dotnet add package HRD.Messaging.Core
dotnet add package HRD.Messaging.Inbox.Sqlite
dotnet add package HRD.Messaging.RabbitMq
```

Replace the last package with `HRD.Messaging.Kafka` or `HRD.Messaging.Aws` when that broker is the one in use. These packages are produced by `dotnet pack` from this repository. They are not published to nuget.org from this workspace.

## Dependency injection

`AddHrdMessaging` takes the `Messaging` configuration section. Register the inbox and one provider, then register each route by name.

```csharp
var messaging = builder.Services
    .AddHrdMessaging(builder.Configuration.GetRequiredSection("Messaging"))
    .AddSqliteInbox()
    .AddRabbitMq();

messaging.AddConsumer<OrderPlaced, OrderPlacedHandler>("orders");
messaging.AddPublisher<InvoiceIssued>("billing");
```

`AddConsumer` registers the handler as scoped and creates a new scope for each delivery. `AddPublisher` registers `IMessagePublisher<T>`. When exactly one route publishes `T`, the unkeyed service is available. When two routes publish the same `T`, inject the keyed service:

```csharp
public sealed class BillingPublisher(
    [FromKeyedServices("billing")] IMessagePublisher<InvoiceIssued> publisher)
{
    public Task PublishAsync(InvoiceIssued invoice, CancellationToken cancellationToken) =>
        publisher.PublishAsync(invoice, invoice.InvoiceId, cancellationToken: cancellationToken);
}
```

Provider names in configuration are canonicalized: `rabbitmq` becomes `RabbitMq`, `kafka` becomes `Kafka`, and `aws` or `sqs` becomes `Aws`. Any other name is kept and can be registered with `AddTransport` for a custom `IMessageTransport`.

Registration validates route names, destination uniqueness, attempt limits, and provider options. Host startup validates broker topology when `ValidateTopology` is true. A missing queue or topic throws `TopologyValidationException` and stops the host. A consumer loop that fails is restarted with backoff from 1 second up to 30 seconds. Cancellation during shutdown is a clean stop.

## Configuration

```json
{
  "Messaging": {
    "Routes": {
      "orders": {
        "Provider": "RabbitMq",
        "ConsumerName": "orders-worker",
        "MessageType": "orders.order-placed.v1",
        "Main": "orders.main",
        "Hospital": "orders.hospital",
        "DeadLetter": "orders.dlq",
        "MaxAttempts": 4,
        "DelaySeconds": 60,
        "InboxLeaseSeconds": 300
      },
      "billing": {
        "Provider": "Kafka",
        "ConsumerName": "billing-worker",
        "MessageType": "billing.invoice-issued.v1",
        "Main": "billing.main",
        "Hospital": "billing.hospital",
        "DeadLetter": "billing.dlq",
        "MaxAttempts": 5,
        "DelaySeconds": 30,
        "InboxLeaseSeconds": 300
      }
    },
    "RabbitMq": {
      "Uri": "amqp://guest:guest@localhost:5672/",
      "PrefetchCount": 1,
      "ValidateTopology": true,
      "RecoveryIntervalSeconds": 5
    },
    "Kafka": {
      "GroupId": "billing-worker",
      "ValidateTopology": true,
      "Producer": { "BootstrapServers": "localhost:9092" },
      "Consumer": { "BootstrapServers": "localhost:9092" }
    },
    "Aws": {
      "Region": "us-east-1",
      "VisibilityTimeoutSeconds": 180,
      "ValidateTopology": true
    },
    "Inbox": { "ConnectionString": "Data Source=inbox.db;Default Timeout=30" }
  }
}
```

`MaxAttempts` includes the first delivery. A value of 4 is one execution plus three retries. `DelaySeconds` is a fixed delay from 1 to 900 seconds. `InboxLeaseSeconds` must be at least 30 and longer than the handler, the broker calls that follow it, and clock skew.

SQS destinations are absolute `http` or `https` queue URLs. Queue names ending in `.fifo` are rejected. Kafka and RabbitMQ destinations are topic and queue names.

The sample `guest` RabbitMQ URI is for a local broker only. Production credentials belong in environment variables, user secrets, or the host secret store. AWS clients use the standard AWS credential chain. Do not put access keys in source.

`samples/Worker` shows one process that selects RabbitMQ, Kafka, or SQS from `Messaging:Provider` and can publish once with the `publish` argument. Provision the destinations first. See [docs/PROVISIONING.md](docs/PROVISIONING.md).

## Publishing and handling

```csharp
public sealed record OrderPlaced(string OrderId, decimal Amount);

public sealed class OrderPlacedHandler(IOrderService orders) : IMessageHandler<OrderPlaced>
{
    public Task HandleAsync(OrderPlaced message, MessageEnvelope envelope, CancellationToken cancellationToken) =>
        orders.PlaceAsync(message, envelope.MessageId, cancellationToken);
}
```

Pass a stable business id as `messageId`. Retries keep that id, the correlation id, and the partition key, and they increment `Attempt`. A missing id is generated once at the first publish.

Throw `PermanentMessageException` when the payload cannot succeed on another attempt. Throw `InfrastructureException` when a dependency is down. The default classifier treats `InfrastructureException`, `InboxBusyException`, and `InboxLeaseLostException` as infrastructure. Every other exception, including `TimeoutException`, is a transient business failure and consumes an attempt. Replace `IFailureClassifier` when a dependency's exception type should be infrastructure instead.

## Main, hospital, and dead letter

1. The provider reads one delivery and calls `MessageProcessor`. Nothing is acknowledged yet.
2. An invalid envelope, an unexpected `MessageType`, or a payload that cannot be deserialized is published to the dead-letter destination. The source is acknowledged only after that publish is confirmed.
3. The inbox claims `(ConsumerName, MessageId)`. A completed claim is acknowledged and the handler does not run. A live claim throws `InboxBusyException`; the provider leaves the source unacknowledged and retries after a short delay.
4. A successful handler completes the claim. The provider then acknowledges, commits, or deletes.
5. A transient failure publishes the same envelope to the hospital with `Attempt + 1` and `NotBeforeUtc`. The source is acknowledged only after the broker confirms that publish. The claim is released so the later delivery can be acquired.
6. A permanent failure, or a transient failure whose attempt has reached `MaxAttempts`, publishes a `DeadLetterRecord` and then acknowledges the source. `LastFailure` stores the exception type name. The exception message and stack trace are omitted.
7. Cancellation and infrastructure failures release the claim and leave the source unacknowledged. The attempt count stays the same.

Hospital behavior is broker-specific:

- **RabbitMQ.** `RunHospitalAsync` does not poll. The hospital queue must be a quorum queue whose TTL equals `DelaySeconds` and whose dead-letter routing key is the main queue, with `at-least-once` dead-letter strategy. Startup checks that the queues exist. It does not read the TTL or dead-letter arguments, so an operator mismatch delays or drops retries outside the library.
- **Kafka.** A second consumer in group `{GroupId}.hospital` reads the hospital topic. A record that is not due pauses that partition, seeks back to it, and keeps calling `Consume` so the group stays alive. The offset is committed after the republish to main is confirmed. Other partitions continue. Records behind the waiting record on the same partition wait with it. A rebalance drops the in-memory due time and reads the record again. A delay beyond 24 hours is dead-lettered. Republishing does not preserve the original partition order.
- **SQS.** The hospital publish sets SQS `DelaySeconds`. A hospital consumer then republishes the body to the main queue. A `NotBeforeUtc` more than `DelaySeconds + 5` seconds in the future is dead-lettered, because Standard queues cannot schedule beyond the per-message delay. Visibility is renewed at one third of the visibility timeout while a delivery is in process. The message is deleted only when processing returns and renewal has not faulted. Retries are sent to the hospital queue, never back to SNS.

## Idempotency

The inbox key is `(ConsumerName, MessageId)`. `SqliteInboxStore` uses WAL, a busy timeout, and `INSERT ... ON CONFLICT DO UPDATE` so one of several concurrent claims wins. `Complete` and `Release` require the claim token and a live lease. An expired lease can be replaced. A completed row stays completed after the lease time passes. There is no retention job.

The SQLite store is safe for one host. Replicas need a shared `IInboxStore`. The library does not renew a lease while the handler runs. Set `InboxLeaseSeconds` above the worst-case handler duration. A lease that expires during processing can allow a second execution.

`Complete` is not in the same transaction as the handler's own database work. A crash after the side effect and before `Complete` runs the handler again. Handlers have to tolerate that repeat, or the application has to complete the inbox in the same transaction as the side effect through its own `IInboxStore`.

Publishing a database change and a message in one atomic step requires an outbox. This library does not implement one.

## Delivery guarantees and limitations

| Guarantee | What the library does |
|---|---|
| At-least-once | The source stays unacknowledged until processing returns successfully. |
| Confirmed transfer | Hospital and dead-letter publishes complete before the source is acknowledged. |
| Stable identity | `MessageId` is unchanged across retries. |
| Attempt accounting | A failed hospital or dead-letter publish releases the claim and does not increment `Attempt`. |
| Duplicate windows | A crash after a confirmed transfer and before the source ack can deliver the transfer twice. A crash after a side effect and before `Complete` can run the handler twice. |
| Ordering | Retries leave the main destination and can be overtaken. Kafka republish and SQS Standard do not preserve order. SQS FIFO is rejected. |
| Scheduling | Delays are 1–900 seconds. RabbitMQ delay is the queue TTL, which must match `DelaySeconds`. Kafka holds the head of the waiting partition. SQS uses the queue delay, which is not a general-purpose scheduler. |
| Poison data | Invalid payloads go to the dead letter when that publish succeeds. If the dead-letter publish fails, the source stays unacknowledged and the same poison delivery returns. |

## Local development and tests

Install the .NET 10 SDK. `global.json` selects `10.0.401` and rolls forward inside the 10.0 feature band. Integration tests need Docker.

```bash
dotnet restore HRD.Messaging.slnx
dotnet build HRD.Messaging.slnx -c Release --no-restore
dotnet test HRD.Messaging.slnx -c Release --no-build --filter "Category!=Integration"
dotnet test HRD.Messaging.slnx -c Release --no-build --filter "Category=Integration"
dotnet pack HRD.Messaging.slnx -c Release --no-build -o artifacts
```

Unit tests cover success, transient and permanent failure, the attempt before the maximum, retry exhaustion, duplicate claims, concurrent claims, lease expiry, release and reclaim, cancellation, infrastructure failure, invalid envelopes and routes, publisher identity, broker publication failure, and acknowledgement withheld until processing returns.

Integration tests use Testcontainers for RabbitMQ 4, Apache Kafka, and LocalStack (SQS and SNS). On a machine where `docker info` fails, those tests are skipped and their fixtures do not start containers. In GitHub Actions, `GITHUB_ACTIONS` is set, Docker is required, and a skipped test fails the workflow. The workflow runs on pushes and pull requests to `main`, and it can be started manually.

On a machine without Docker the broker tests are skipped. The GitHub-hosted run on 17 December 2026, commit `b1a5ea6`, is the executed result:

| Suite | Passed | Failed | Skipped |
|---|---|---|---|
| Unit | 43 | 0 | 0 |
| Integration (RabbitMQ 6, Kafka 3, SQS/SNS 4) | 13 | 0 | 0 |

Unit-test line coverage was 40.6% (367 of 904). Integration-test line coverage was 54.9% (496 of 904): Core 37.4% in that slice, SQLite inbox 88.0%, RabbitMQ 62.7%, Kafka 70.9%, AWS 50.3%. The two reports are separate because the runs use different filters. `dotnet list package --vulnerable --include-transitive` reported no known vulnerable packages.

## NuGet packages

`dotnet pack HRD.Messaging.slnx -c Release -o artifacts` produces version `0.1.0` packages and symbol packages:

- `HRD.Messaging.Core`
- `HRD.Messaging.RabbitMq`
- `HRD.Messaging.Kafka`
- `HRD.Messaging.Aws`
- `HRD.Messaging.Inbox.Sqlite`

Each package includes this README and the MIT `LICENSE`, and records `https://github.com/FabricioDinizBH/HRD.Messaging` as the repository URL. The test project and the sample worker are not packed. The CI workflow uploads the packages as build artifacts. It does not push them to NuGet.org, and this repository does not configure automatic package publishing.

## Project status

| Area | Current state |
|---|---|
| Version | 0.1.0, active development |
| License | MIT |
| NuGet.org | Not published |
| Local unit tests | Passing on the authoring machine |
| Broker integration tests | Passed in CI: 13 passed, 0 failed, 0 skipped |
| Stable GitHub release | Not created. Version 0.1.0 remains an active-development release |

Known limitations are in the delivery table above. Planned work is in [docs/ROADMAP.md](docs/ROADMAP.md). Broker setup is in [docs/PROVISIONING.md](docs/PROVISIONING.md). Contribution rules are in [CONTRIBUTING.md](CONTRIBUTING.md). Vulnerability reports are in [SECURITY.md](SECURITY.md). The change history is in [CHANGELOG.md](CHANGELOG.md).

## License

MIT. Copyright (c) 2026 HRD Tech. See [LICENSE](LICENSE).
