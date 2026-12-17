# Security policy

HRD.Messaging 0.1.0 is under active development. The supported line is the `main` branch of this repository.

## Reporting a vulnerability

Report a vulnerability through GitHub Security Advisories for this repository. Do not open a public issue, pull request, or discussion that includes exploit details, credentials, or private message payloads.

Include the affected version, the provider, and a description that is enough to reproduce the issue without embedding secrets. A maintainer will acknowledge the report and agree on a fix before any public description.

## Handling secrets

The sample configuration uses a localhost RabbitMQ `guest` URI and placeholder AWS queue URLs. Those values are for local development. Production credentials belong in the host environment, a user-secrets store, or a secret manager. Do not commit access keys, SASL passwords, connection strings for private brokers, or certificate private keys.

Dead-letter records keep the original payload and the exception type name. They omit exception messages and stack traces. Treat dead-letter destinations as sensitive and restrict who can read them.

## Dependencies

CI runs `dotnet list package --vulnerable --include-transitive` on every pull request and push to `main`. A known vulnerability of moderate severity or higher fails the build through NuGet audit as well.
