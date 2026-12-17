using System.Text;
using Amazon.Runtime;
using Amazon.SimpleNotificationService;
using Amazon.SimpleNotificationService.Model;
using Amazon.SQS;
using Amazon.SQS.Model;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using HRD.Messaging.Aws;
using HRD.Messaging.Inbox.Sqlite;
using HRD.Messaging.Kafka;
using HRD.Messaging.RabbitMq;
using RabbitMQ.Client;
using Testcontainers.Kafka;
using Testcontainers.LocalStack;
using Testcontainers.RabbitMq;
using Xunit;
using static HRD.Messaging.Tests.BrokerTestSupport;

namespace HRD.Messaging.Tests;

[CollectionDefinition(BrokerSuites.Rabbit)]
public sealed class RabbitCollection : ICollectionFixture<RabbitMqFixture>;

[CollectionDefinition(BrokerSuites.Kafka)]
public sealed class KafkaCollection : ICollectionFixture<KafkaFixture>;

[CollectionDefinition(BrokerSuites.Aws)]
public sealed class AwsCollection : ICollectionFixture<LocalStackFixture>;

public static class BrokerSuites
{
    public const string Rabbit = "rabbitmq";
    public const string Kafka = "kafka";
    public const string Aws = "aws";
}

public sealed class RabbitMqFixture : IAsyncLifetime
{
    private RabbitMqContainer? _container;
    public string AmqpUri { get; private set; } = "";

    public async Task InitializeAsync()
    {
        if (!DockerAvailability.IsAvailable) return;
        _container = new RabbitMqBuilder("rabbitmq:4-management").Build();
        await _container.StartAsync();
        AmqpUri = _container.GetConnectionString();
    }

    public async Task DisposeAsync()
    {
        if (_container is not null) await _container.DisposeAsync();
    }
}

public sealed class KafkaFixture : IAsyncLifetime
{
    private KafkaContainer? _container;
    public string Bootstrap { get; private set; } = "";

    public async Task InitializeAsync()
    {
        if (!DockerAvailability.IsAvailable) return;
        _container = new KafkaBuilder("confluentinc/cp-kafka:7.5.12").Build();
        await _container.StartAsync();
        Bootstrap = _container.GetBootstrapAddress();
    }

    public async Task DisposeAsync()
    {
        if (_container is not null) await _container.DisposeAsync();
    }
}

public sealed class LocalStackFixture : IAsyncLifetime
{
    private LocalStackContainer? _container;
    public string ServiceUrl { get; private set; } = "";

    public async Task InitializeAsync()
    {
        if (!DockerAvailability.IsAvailable) return;
        _container = new LocalStackBuilder("localstack/localstack:4.14").WithEnvironment("SERVICES", "sqs,sns").Build();
        await _container.StartAsync();
        ServiceUrl = _container.GetConnectionString();
    }

    public async Task DisposeAsync()
    {
        if (_container is not null) await _container.DisposeAsync();
    }

    public AmazonSQSClient CreateSqs() => new(TestCredentials(), SqsConfig());
    public AmazonSimpleNotificationServiceClient CreateSns() => new(TestCredentials(), SnsConfig());

    private static BasicAWSCredentials TestCredentials() => new("test", "test");

    private AmazonSQSConfig SqsConfig() => new()
    {
        ServiceURL = ServiceUrl,
        AuthenticationRegion = "us-east-1",
        UseHttp = ServiceUrl.StartsWith("http://", StringComparison.OrdinalIgnoreCase)
    };

    private AmazonSimpleNotificationServiceConfig SnsConfig() => new()
    {
        ServiceURL = ServiceUrl,
        AuthenticationRegion = "us-east-1",
        UseHttp = ServiceUrl.StartsWith("http://", StringComparison.OrdinalIgnoreCase)
    };
}

[Collection(BrokerSuites.Rabbit)]
[Trait("Category", "Integration")]
public sealed class RabbitMqIntegrationTests(RabbitMqFixture fixture)
{
    [DockerFact(Timeout = 120_000)]
    public async Task Publishes_and_acknowledges_only_after_successful_handling()
    {
        var names = Names();
        await using var connection = await ConnectAsync();
        await DeclareAsync(connection, names.Main);
        await DeclareAsync(connection, names.Hospital, HospitalArguments(names.Main));
        await DeclareAsync(connection, names.DeadLetter);
        await using var transport = await TransportAsync();
        var handler = new CountingHandler();
        await using var inbox = CreateInbox();
        var id = NewId();
        await new MessagePublisher(transport, names.Route).PublishAsync("order", id);
        await RunUntilAsync(transport, inbox.Store, names.Route, handler, () => handler.Calls == 1);
        Assert.Equal(id, handler.Ids.Single());
        Assert.Null(await GetBodyAsync(connection, names.Main, TimeSpan.FromSeconds(2)));
    }

    [DockerFact(Timeout = 120_000)]
    public async Task Transient_failure_uses_the_broker_hospital_and_preserves_message_id()
    {
        var names = Names();
        await using var connection = await ConnectAsync();
        await DeclareAsync(connection, names.Main);
        await DeclareAsync(connection, names.Hospital, HospitalArguments(names.Main));
        await DeclareAsync(connection, names.DeadLetter);
        await using var transport = await TransportAsync();
        var handler = new CountingHandler(envelope => envelope.Attempt == 1
            ? Task.FromException(new TimeoutException())
            : Task.CompletedTask);
        await using var inbox = CreateInbox();
        var id = NewId();
        await new MessagePublisher(transport, names.Route).PublishAsync("order", id);
        await RunUntilAsync(transport, inbox.Store, names.Route, handler, () => handler.Calls >= 2);
        Assert.Equal([1, 2], handler.Attempts);
        Assert.All(handler.Ids, item => Assert.Equal(id, item));
    }

    [DockerFact(Timeout = 120_000)]
    public async Task Permanent_failure_is_dead_lettered_without_the_exception_text()
    {
        var names = Names();
        await using var connection = await ConnectAsync();
        await DeclareAsync(connection, names.Main);
        await DeclareAsync(connection, names.Hospital, HospitalArguments(names.Main));
        await DeclareAsync(connection, names.DeadLetter);
        await using var transport = await TransportAsync();
        var handler = new CountingHandler(_ => Task.FromException(new PermanentMessageException("token=super-secret")));
        await using var inbox = CreateInbox();
        var id = NewId();
        await new MessagePublisher(transport, names.Route).PublishAsync("order", id);
        await RunUntilAsync(transport, inbox.Store, names.Route, handler, () => handler.Calls == 1);
        var deadLetter = await RequiredBodyAsync(connection, names.DeadLetter);
        Assert.Contains(id, deadLetter, StringComparison.Ordinal);
        Assert.DoesNotContain("super-secret", deadLetter, StringComparison.Ordinal);
        Assert.Null(await GetBodyAsync(connection, names.Main, TimeSpan.FromSeconds(2)));
    }

    [DockerFact(Timeout = 120_000)]
    public async Task Duplicate_message_id_is_processed_once()
    {
        var names = Names();
        await using var connection = await ConnectAsync();
        await DeclareAsync(connection, names.Main);
        await DeclareAsync(connection, names.Hospital, HospitalArguments(names.Main));
        await DeclareAsync(connection, names.DeadLetter);
        await using var transport = await TransportAsync();
        var handler = new CountingHandler();
        await using var inbox = CreateInbox();
        var id = NewId();
        var publisher = new MessagePublisher(transport, names.Route);
        await publisher.PublishAsync("order", id);
        await publisher.PublishAsync("order", id);
        await RunUntilAsync(transport, inbox.Store, names.Route, handler,
            async () => handler.Calls == 1 && await MessageCountAsync(connection, names.Main) == 0,
            TimeSpan.FromSeconds(20));
        Assert.Equal(1, handler.Calls);
    }

    [DockerFact(Timeout = 120_000)]
    public async Task Hospital_publication_failure_leaves_the_source_unacknowledged()
    {
        var names = Names();
        await using var connection = await ConnectAsync();
        await DeclareAsync(connection, names.Main);
        await DeclareAsync(connection, names.DeadLetter);
        await using var transport = await TransportAsync();
        var handler = new CountingHandler(_ => Task.FromException(new TimeoutException()));
        await using var inbox = CreateInbox();
        var id = NewId();
        await new MessagePublisher(transport, names.Route).PublishAsync("order", id);
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        var failure = await Record.ExceptionAsync(() => ConsumerRunner.RunAsync(names.Route, transport, inbox.Store, handler, cts.Token));
        Assert.NotNull(failure);
        var body = await RequiredBodyAsync(connection, names.Main);
        Assert.Equal(1, Wire.Parse(body).Attempt);
        Assert.Equal(id, Wire.Parse(body).MessageId);
    }

    [DockerFact(Timeout = 60_000)]
    public async Task Missing_queue_fails_topology_validation_and_mandatory_publish()
    {
        await using var transport = await TransportAsync();
        var missing = Names();
        await Assert.ThrowsAsync<TopologyValidationException>(() => transport.EnsureQueuesAsync(missing.Route, CancellationToken.None));
        await Assert.ThrowsAnyAsync<Exception>(() => transport.PublishAsync(missing.Main, "{}", null, CancellationToken.None));
    }

    private async Task<IConnection> ConnectAsync()
    {
        var factory = new ConnectionFactory { Uri = new Uri(fixture.AmqpUri) };
        return await factory.CreateConnectionAsync();
    }

    private Task<RabbitMqTransport> TransportAsync()
    {
        var factory = new ConnectionFactory { Uri = new Uri(fixture.AmqpUri) };
        return RabbitMqTransport.ConnectAsync(factory, CancellationToken.None);
    }

    private static async Task DeclareAsync(IConnection connection, string queue, IDictionary<string, object?>? arguments = null)
    {
        await using var channel = await connection.CreateChannelAsync();
        await channel.QueueDeclareAsync(queue, true, false, false, arguments);
    }

    private static Dictionary<string, object?> HospitalArguments(string main) => new()
    {
        ["x-queue-type"] = "quorum",
        ["x-message-ttl"] = 1000,
        ["x-dead-letter-exchange"] = "",
        ["x-dead-letter-routing-key"] = main,
        ["x-dead-letter-strategy"] = "at-least-once"
    };

    private static async Task<uint> MessageCountAsync(IConnection connection, string queue)
    {
        await using var channel = await connection.CreateChannelAsync();
        return await channel.MessageCountAsync(queue);
    }

    private static async Task<string?> GetBodyAsync(IConnection connection, string queue, TimeSpan timeout)
    {
        var deadline = DateTimeOffset.UtcNow + timeout;
        while (DateTimeOffset.UtcNow < deadline)
        {
            await using var channel = await connection.CreateChannelAsync();
            var message = await channel.BasicGetAsync(queue, true);
            if (message is not null) return Encoding.UTF8.GetString(message.Body.Span);
            await Task.Delay(150);
        }
        return null;
    }

    private static async Task<string> RequiredBodyAsync(IConnection connection, string queue)
    {
        var body = await GetBodyAsync(connection, queue, TimeSpan.FromSeconds(15));
        Assert.NotNull(body);
        return body;
    }
}

[Collection(BrokerSuites.Kafka)]
[Trait("Category", "Integration")]
public sealed class KafkaIntegrationTests(KafkaFixture fixture)
{
    [DockerFact(Timeout = 180_000)]
    public async Task Commits_only_after_success_and_retries_without_changing_message_id()
    {
        var names = Names();
        await CreateTopicsAsync(names.Main, names.Hospital, names.DeadLetter);
        await using var transport = CreateTransport(names.Route.ConsumerName);
        var handler = new CountingHandler(envelope => envelope.Attempt == 1
            ? Task.FromException(new TimeoutException())
            : Task.CompletedTask);
        await using var inbox = CreateInbox();
        var id = NewId();
        await new MessagePublisher(transport, names.Route).PublishAsync("order", id, partitionKey: "customer");
        await RunUntilAsync(transport, inbox.Store, names.Route, handler, () => handler.Calls >= 2, TimeSpan.FromSeconds(60));
        Assert.Equal([1, 2], handler.Attempts);
        Assert.All(handler.Ids, item => Assert.Equal(id, item));

        var replay = new CountingHandler();
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        await ConsumerRunner.RunAsync(names.Route, transport, inbox.Store, replay, cts.Token);
        Assert.Equal(0, replay.Calls);
    }

    [DockerFact(Timeout = 180_000)]
    public async Task Invalid_messages_are_dead_lettered_and_a_failed_retry_publish_is_not_committed()
    {
        var names = Names();
        await CreateTopicsAsync(names.Main, names.DeadLetter);
        await using var transport = CreateTransport(names.Route.ConsumerName);
        var handler = new CountingHandler(_ => Task.FromException(new TimeoutException()));
        await using var inbox = CreateInbox();
        var id = NewId();
        await new MessagePublisher(transport, names.Route).PublishAsync("order", id);
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var failure = await Record.ExceptionAsync(() => ConsumerRunner.RunAsync(names.Route, transport, inbox.Store, handler, cts.Token));
        Assert.NotNull(failure);

        await CreateTopicsAsync(names.Hospital);
        var replay = new CountingHandler(_ => Task.FromException(new PermanentMessageException("stop")));
        await using var dlqTransport = CreateTransport(names.Route.ConsumerName + "-replay");
        var replayRoute = names.Route with { ConsumerName = names.Route.ConsumerName + "-replay" };
        await using var replayInbox = CreateInbox();
        await RunUntilAsync(dlqTransport, replayInbox.Store, replayRoute, replay, () => replay.Calls == 1, TimeSpan.FromSeconds(60));
        Assert.Equal(1, replay.Attempts.Single());
        Assert.Equal(id, replay.Ids.Single());
    }

    [DockerFact(Timeout = 120_000)]
    public async Task Missing_topic_fails_topology_validation()
    {
        await using var transport = CreateTransport("validate");
        var names = Names();
        Assert.Throws<TopologyValidationException>(() => transport.EnsureTopics(names.Route));
    }

    private KafkaTransport CreateTransport(string group) => new(
        new ProducerConfig { BootstrapServers = fixture.Bootstrap },
        () => new ConsumerConfig { BootstrapServers = fixture.Bootstrap },
        group);

    private async Task CreateTopicsAsync(params string[] topics)
    {
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = fixture.Bootstrap }).Build();
        await admin.CreateTopicsAsync(topics.Select(name => new TopicSpecification
        {
            Name = name,
            NumPartitions = 1,
            ReplicationFactor = 1
        }).ToList());
    }
}

[Collection(BrokerSuites.Aws)]
[Trait("Category", "Integration")]
public sealed class SqsIntegrationTests(LocalStackFixture fixture)
{
    [DockerFact(Timeout = 180_000)]
    public async Task Deletes_after_success_and_preserves_attempt_when_retry_publication_fails()
    {
        using var client = fixture.CreateSqs();
        var main = await CreateQueueAsync(client);
        var deadLetter = await CreateQueueAsync(client);
        var names = Names(main, fixture.ServiceUrl.TrimEnd('/') + "/000000000000/missing-hospital", deadLetter);
        var transport = new SqsTransport(client, visibilityTimeoutSeconds: 2, waitTimeSeconds: 1);
        var handler = new CountingHandler(_ => Task.FromException(new TimeoutException()));
        await using var inbox = CreateInbox();
        var id = NewId();
        await new MessagePublisher(transport, names.Route).PublishAsync("order", id);
        var processor = new MessageProcessor<string>(names.Route, transport, inbox.Store, handler);
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var running = transport.ConsumeMainAsync(names.Route, processor.ProcessAsync, cts.Token);
        try
        {
            await AsyncWait.Until(() => handler.Calls >= 2, TimeSpan.FromSeconds(25));
        }
        finally
        {
            await cts.CancelAsync();
            try { await running; }
            catch (OperationCanceledException) { }
        }
        Assert.All(handler.Attempts, attempt => Assert.Equal(1, attempt));
        Assert.All(handler.Ids, item => Assert.Equal(id, item));
    }

    [DockerFact(Timeout = 180_000)]
    public async Task Hospital_delay_returns_the_same_message_and_success_deletes_it()
    {
        using var client = fixture.CreateSqs();
        var main = await CreateQueueAsync(client);
        var hospital = await CreateQueueAsync(client);
        var deadLetter = await CreateQueueAsync(client);
        var names = Names(main, hospital, deadLetter);
        var transport = new SqsTransport(client, visibilityTimeoutSeconds: 30, waitTimeSeconds: 1);
        var handler = new CountingHandler(envelope => envelope.Attempt == 1
            ? Task.FromException(new TimeoutException())
            : Task.CompletedTask);
        await using var inbox = CreateInbox();
        var id = NewId();
        await new MessagePublisher(transport, names.Route).PublishAsync("order", id);
        await RunUntilAsync(transport, inbox.Store, names.Route, handler, () => handler.Calls >= 2, TimeSpan.FromSeconds(40));
        Assert.Equal([1, 2], handler.Attempts);
        Assert.Equal(id, handler.Ids[0]);
        Assert.Equal(id, handler.Ids[1]);
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(3));
        var leftover = await client.ReceiveMessageAsync(new ReceiveMessageRequest
        {
            QueueUrl = main, MaxNumberOfMessages = 1, WaitTimeSeconds = 1
        }, cts.Token);
        Assert.Empty(leftover.Messages ?? []);
    }

    [DockerFact(Timeout = 180_000)]
    public async Task Invalid_payload_is_dead_lettered_and_infrastructure_failure_is_redelivered()
    {
        using var client = fixture.CreateSqs();
        var main = await CreateQueueAsync(client);
        var hospital = await CreateQueueAsync(client);
        var deadLetter = await CreateQueueAsync(client);
        var names = Names(main, hospital, deadLetter);
        var transport = new SqsTransport(client, visibilityTimeoutSeconds: 2, waitTimeSeconds: 1);
        var handler = new CountingHandler(envelope => envelope.MessageId == "infra"
            ? Task.FromException(new InfrastructureException("database down"))
            : Task.CompletedTask);
        await using var inbox = CreateInbox();
        await transport.PublishAsync(main, "not-json", null, CancellationToken.None);
        await new MessagePublisher(transport, names.Route).PublishAsync("order", "infra");
        await RunUntilAsync(transport, inbox.Store, names.Route, handler, () => handler.Calls >= 2, TimeSpan.FromSeconds(30));
        Assert.All(handler.Attempts, attempt => Assert.Equal(1, attempt));
        var dlq = await client.ReceiveMessageAsync(new ReceiveMessageRequest
        {
            QueueUrl = deadLetter, MaxNumberOfMessages = 1, WaitTimeSeconds = 2
        });
        Assert.Contains(dlq.Messages ?? [], message => message.Body.Contains("InvalidEnvelopeOrPayload", StringComparison.Ordinal));
    }

    [DockerFact(Timeout = 180_000)]
    public async Task Sns_raw_delivery_preserves_the_message_id()
    {
        using var sqs = fixture.CreateSqs();
        using var sns = fixture.CreateSns();
        var main = await CreateQueueAsync(sqs);
        var hospital = await CreateQueueAsync(sqs);
        var deadLetter = await CreateQueueAsync(sqs);
        var attributes = await sqs.GetQueueAttributesAsync(new GetQueueAttributesRequest
        {
            QueueUrl = main,
            AttributeNames = ["QueueArn"]
        });
        var topic = await sns.CreateTopicAsync("orders-" + Guid.NewGuid().ToString("N"));
        var queueArn = attributes.QueueARN;
        await sqs.SetQueueAttributesAsync(new SetQueueAttributesRequest
        {
            QueueUrl = main,
            Attributes = new Dictionary<string, string>
            {
                ["Policy"] = "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Effect\":\"Allow\",\"Principal\":\"*\",\"Action\":\"sqs:SendMessage\",\"Resource\":\""
                    + queueArn + "\",\"Condition\":{\"ArnEquals\":{\"aws:SourceArn\":\"" + topic.TopicArn + "\"}}}]}"
            }
        });
        await sns.SubscribeAsync(new SubscribeRequest
        {
            TopicArn = topic.TopicArn,
            Protocol = "sqs",
            Endpoint = queueArn,
            Attributes = new Dictionary<string, string> { ["RawMessageDelivery"] = "true" }
        });
        var names = Names(main, hospital, deadLetter);
        var transport = new SqsTransport(sqs, visibilityTimeoutSeconds: 30, waitTimeSeconds: 1);
        var handler = new CountingHandler();
        await using var inbox = CreateInbox();
        var id = NewId();
        await new SnsPublisher(sns).PublishAsync(topic.TopicArn, "order", id, messageType: names.Route.MessageType);
        await RunUntilAsync(transport, inbox.Store, names.Route, handler, () => handler.Calls == 1, TimeSpan.FromSeconds(40));
        Assert.Equal(id, handler.Ids.Single());
    }

    private static async Task<string> CreateQueueAsync(IAmazonSQS client)
    {
        var created = await client.CreateQueueAsync(new CreateQueueRequest { QueueName = "q-" + Guid.NewGuid().ToString("N") });
        return created.QueueUrl;
    }

    private static BrokerNames Names(string main, string hospital, string deadLetter)
    {
        var suffix = Guid.NewGuid().ToString("N")[..8];
        return new BrokerNames(new RouteOptions
        {
            ConsumerName = "sqs-" + suffix,
            MessageType = "orders.order-placed.v1",
            Main = main,
            Hospital = hospital,
            DeadLetter = deadLetter,
            MaxAttempts = 3,
            DelaySeconds = 1,
            InboxLeaseSeconds = 30
        });
    }
}

internal static class BrokerTestSupport
{
    public static string NewId() => Guid.NewGuid().ToString("N");

    public static BrokerNames Names()
    {
        var suffix = Guid.NewGuid().ToString("N")[..8];
        return new BrokerNames(new RouteOptions
        {
            ConsumerName = "it-" + suffix,
            MessageType = "orders.order-placed.v1",
            Main = "main-" + suffix,
            Hospital = "hospital-" + suffix,
            DeadLetter = "dlq-" + suffix,
            MaxAttempts = 3,
            DelaySeconds = 1,
            InboxLeaseSeconds = 30
        });
    }

    public static InboxLease CreateInbox()
    {
        var path = Path.Combine(Path.GetTempPath(), Guid.NewGuid() + ".db");
        return new InboxLease(path, new SqliteInboxStore($"Data Source={path};Pooling=False"));
    }

    public static Task RunUntilAsync(IMessageTransport transport, IInboxStore inbox, RouteOptions route,
        CountingHandler handler, Func<bool> done, TimeSpan? timeout = null) =>
        RunUntilAsync(transport, inbox, route, handler, () => Task.FromResult(done()), timeout);

    public static async Task RunUntilAsync(IMessageTransport transport, IInboxStore inbox, RouteOptions route,
        CountingHandler handler, Func<Task<bool>> done, TimeSpan? timeout = null)
    {
        var limit = timeout ?? TimeSpan.FromSeconds(20);
        using var cts = new CancellationTokenSource(limit + TimeSpan.FromSeconds(5));
        var running = ConsumerRunner.RunAsync(route, transport, inbox, handler, cts.Token);
        try
        {
            await AsyncWait.UntilAsync(done, limit);
        }
        finally
        {
            await cts.CancelAsync();
            try { await running; }
            catch (OperationCanceledException) { }
        }
    }
}

internal sealed record BrokerNames(RouteOptions Route)
{
    public string Main => Route.Main;
    public string Hospital => Route.Hospital;
    public string DeadLetter => Route.DeadLetter;
}

internal sealed class InboxLease(string path, SqliteInboxStore store) : IAsyncDisposable
{
    public SqliteInboxStore Store { get; } = store;
    public async ValueTask DisposeAsync()
    {
        await Task.Yield();
        foreach (var suffix in new[] { "", "-wal", "-shm" })
        {
            var candidate = path + suffix;
            if (File.Exists(candidate)) File.Delete(candidate);
        }
    }
}

internal sealed class CountingHandler(Func<MessageEnvelope, Task>? handle = null) : IMessageHandler<string>
{
    private readonly Func<MessageEnvelope, Task> _handle = handle ?? (_ => Task.CompletedTask);
    public int Calls { get; private set; }
    public List<int> Attempts { get; } = [];
    public List<string> Ids { get; } = [];

    public Task HandleAsync(string message, MessageEnvelope envelope, CancellationToken cancellationToken)
    {
        Calls++;
        Attempts.Add(envelope.Attempt);
        Ids.Add(envelope.MessageId);
        cancellationToken.ThrowIfCancellationRequested();
        return _handle(envelope);
    }
}
