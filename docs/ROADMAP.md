# Roadmap

HRD.Messaging 0.1.0 is an open-source project under active development. It builds and packs on .NET 10. Unit tests and the RabbitMQ, Kafka, and LocalStack integration tests pass in GitHub Actions. Locally the broker tests run when Docker is available and are skipped when it is not. The workflow fails if Docker is missing or a broker test is skipped. Packages are still not published to NuGet.org, and there is no stable GitHub release.

## Done in 0.1.0

- .NET 10 target, pinned package versions, and a Release build with no warnings.
- RabbitMQ confirms and manual ack, Kafka manual commit and partition pause, SQS delay plus visibility renewal, SNS raw fan-out.
- Inbox claim, token fencing, lease expiry, and a classifier that keeps infrastructure failures off the business attempt counter.
- Named routes, startup validation, and independent provider packages.
- Testcontainers coverage for success, retry, dead letter, duplicates, publication failure, and missing topology. The CI workflow on `ubuntu-latest` runs that suite and rejects a skipped result.

## Next verification

- Run the RabbitMQ, Kafka, and LocalStack suites on a Docker host and keep the assertions as they are.
- Add a kill point after a confirmed hospital publish and before the source ack, and assert the resulting duplicate rather than message loss.
- Confirm the RabbitMQ hospital TTL and dead-letter arguments. Passive declare only checks that the queue exists.
- Exercise connection recovery, Kafka rebalance during a paused partition, and SQS visibility renewal failure against the real clients.

## Later capability

- A shared SQL inbox with lease renewal, fencing, and retention. The SQLite store remains the single-host implementation.
- An outbox for a database write and a publish that commit together. Handlers stay responsible for their own idempotency until that exists.
- OpenTelemetry spans and metrics for publish, consume, retry, dead letter, inbox outcome, and reconnect. Logs stay free of payloads and exception text.
- Operator replay of one dead-letter record, preserving `MessageId` unless the operator requests a new business operation.
- Health checks for broker connectivity and inbox availability.
- Delays longer than 900 seconds through a durable scheduler. The current cap matches SQS and is validated for every provider.

Exactly-once processing and SQS FIFO are outside this design. A future batching helper, if one is added, stays out of the core contracts.
