# Changelog

All notable changes to HRD.Messaging are recorded here. The project is under active development. Versions follow semantic versioning once packages are published. Nothing in this file has been published to NuGet.org.

## 0.1.0 — 2026-12-16

Initial source release.

- Broker-independent envelope, handler, publisher, processor, and inbox contracts for .NET 10.
- RabbitMQ, Apache Kafka, and Amazon SQS transports, plus an SNS fan-out publisher.
- Configurable main, hospital, and dead-letter destinations, with provider-specific delay and acknowledgement.
- SQLite inbox for a single host, with atomic claims keyed by consumer and message id.
- Dependency injection for named routes, startup validation, and optional topology checks.
- Unit tests and Testcontainers integration tests. Local machines skip the broker tests when Docker is absent. GitHub Actions fails if those tests are skipped.
- Five packable libraries, version 0.1.0, MIT license. Package publishing is manual and is not configured.
