# Contributing

HRD.Messaging is an open-source project under active development. Version 0.1.0 is the current source release. Issues and pull requests are welcome. The default branch is `main`.

## Development setup

- .NET 10 SDK. `global.json` selects 10.0.401 and rolls forward within the 10.0 feature band.
- Docker, when you run the RabbitMQ, Kafka, or LocalStack integration tests.

```bash
dotnet restore HRD.Messaging.slnx
dotnet build HRD.Messaging.slnx -c Release --no-restore
dotnet test HRD.Messaging.slnx -c Release --no-build --filter "Category!=Integration"
dotnet test HRD.Messaging.slnx -c Release --no-build --filter "Category=Integration"
```

Without Docker, the integration tests skip on a local machine. In GitHub Actions they must run. A skipped integration test fails the workflow. Do not weaken an assertion, delete a test, or mock a broker acknowledgement to make CI pass.

## Pull requests

- Target `main`.
- Keep the broker-independent contracts in `HRD.Messaging.Core`. Provider packages implement `IMessageTransport` and stay optional references.
- Preserve the MIT license and the current version unless the maintainers decide on a version change.
- Describe the behavior change and how you tested it.
- CI restores, audits packages, builds Release, runs unit and integration tests with coverage, packs the libraries, and uploads the results. It does not publish to NuGet.org.

## Design constraints

- Delivery stays at-least-once. Do not document exactly-once processing.
- A failed transfer to the hospital or dead letter must leave the source unacknowledged and must not consume a business attempt.
- Infrastructure failures and cancellation are separate from business retries.
- `MessageId` stays stable across retries.
- Sample configuration may contain local placeholders such as `guest` on localhost or `test` credentials for LocalStack. Do not add production credentials, tokens, or private connection strings.

## Reporting issues

Use a GitHub issue for bugs and feature requests. Include the provider, the route configuration with secrets removed, and the relevant test or log. Security reports follow [SECURITY.md](SECURITY.md).
