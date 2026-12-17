# Broker provisioning

Create the three destinations before the host starts. With `ValidateTopology` left at its default, startup fails when a queue or topic is missing. Production topology belongs in the deployment owner's infrastructure code. The commands below are local illustrations.

The integration tests start their own brokers with Testcontainers: `rabbitmq:4-management`, `confluentinc/cp-kafka:7.5.12`, and `localstack/localstack:4.14` with SQS and SNS. LocalStack 4.14 is used so the suite does not need a LocalStack auth token. The RabbitMQ test container's default user is `rabbitmq`, not `guest`. The sample application's `guest` URI is only for a local broker you start yourself.

## RabbitMQ

```bash
docker run --rm --name hrd-rabbit -p 127.0.0.1:5672:5672 -p 127.0.0.1:15672:15672 rabbitmq:4-management
```

Create durable quorum queues `orders.main`, `orders.hospital`, and `orders.dlq`. For a route whose `DelaySeconds` is 60, the hospital policy is:

```bash
docker exec hrd-rabbit rabbitmqctl set_policy hrd-hospital '^orders\.hospital$' \
  '{"message-ttl":60000,"dead-letter-exchange":"","dead-letter-routing-key":"orders.main","dead-letter-strategy":"at-least-once","overflow":"reject-publish"}' \
  --apply-to quorum_queues --priority 10
```

`message-ttl` must equal `DelaySeconds` in milliseconds. The library's startup check is a passive queue declare. It confirms the queue exists and does not read the TTL or dead-letter arguments. A mismatched policy delays or reroutes messages outside the application's attempt counter.

The client enables automatic connection recovery, publisher confirms, and mandatory publish. Prefetch defaults to 1. A failed confirm or an unroutable publish throws, and the source delivery stays unacknowledged. Closing a channel requeues unacknowledged deliveries.

Quorum queues need a healthy cluster and the feature flags required by `at-least-once` dead lettering. Do not enable a broker delivery limit that drops messages before the application dead letter. The application does not run a hospital consumer for RabbitMQ.

References: [Dead Letter Exchanges](https://www.rabbitmq.com/docs/dlx), [Quorum Queues](https://www.rabbitmq.com/docs/quorum-queues), [.NET client](https://www.rabbitmq.com/client-libraries/dotnet-api-guide).

## Apache Kafka

```bash
kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic orders.main --partitions 3 --replication-factor 1
kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic orders.hospital --partitions 3 --replication-factor 1
kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic orders.dlq --partitions 3 --replication-factor 1
```

Replication factor 1 is for a single local broker. Production topics need a replication factor and `min.insync.replicas` that match the durability target.

The main consumer uses `Kafka:GroupId`. The hospital consumer uses `{GroupId}.hospital`. The producer is idempotent, requires `acks=all`, and does not auto-create topics. Offsets are committed only after the handler completes or after a hospital record has been republished to main. Auto-commit stays off.

A hospital record whose `NotBeforeUtc` is still in the future pauses that partition and seeks back to the record. The consumer keeps polling so it can heartbeat. Other partitions proceed. Records later in the paused partition wait until the due record is republished. A revoke forgets the in-memory due time and leaves the offset uncommitted, so the record is read again. Delays longer than 24 hours are published to the dead-letter topic. Republish uses the original key and does not restore the previous partition order.

Put SASL, TLS, and bootstrap servers in `Kafka:Producer` and `Kafka:Consumer`. Read secrets from the environment or a secret store.

Reference: [Confluent .NET client](https://docs.confluent.io/kafka-clients/dotnet/current/overview.html).

## Amazon SQS and SNS

```bash
aws sqs create-queue --queue-name orders-main
aws sqs create-queue --queue-name orders-hospital
aws sqs create-queue --queue-name orders-dlq
```

Store the returned queue URLs in `Main`, `Hospital`, and `DeadLetter`. The library rejects names and URLs that end in `.fifo`. Standard queues do not provide FIFO ordering.

Set the visibility timeout above normal processing time. The transport renews visibility at one third of that timeout while a delivery is being handled. Renewal failure leaves the message in the queue and does not delete it. `VisibilityTimeoutSeconds` in configuration must be from 30 to 43200. `DelaySeconds` on the route is sent as the SQS per-message delay on the hospital publish and cannot exceed 900.

Configure a queue redrive policy only as a backstop for deliveries that crash before the application can dead-letter them. Point it at an operational queue that is distinct from the application dead-letter destination. Retention must cover the outage and replay window.

Least-privilege IAM for the worker:

- `sqs:ReceiveMessage`, `sqs:DeleteMessage`, `sqs:ChangeMessageVisibility`, and `sqs:SendMessage` on the main and hospital queues.
- `sqs:SendMessage` on the application dead-letter queue. Inspection and replay use a separate operator role.
- KMS permissions when a queue uses a customer managed key.

SNS is optional fan-out. Create a Standard topic, subscribe the main queue with `RawMessageDelivery=true`, and allow only that topic in the queue policy. Publish with the route's `MessageType` and a stable message id. Hospital and dead-letter traffic stay on SQS so other subscribers do not observe retries.

The AWS SDK credential chain supplies credentials. `Aws:ServiceUrl` is for a local endpoint such as LocalStack and must be `http` or `https`. Leave it empty in AWS.

References: [SQS delay queues](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-delay-queues.html), [SNS to SQS](https://docs.aws.amazon.com/sns/latest/dg/sns-sqs-as-subscriber.html), [raw message delivery](https://docs.aws.amazon.com/sns/latest/dg/sns-large-payload-raw-message-delivery.html).
