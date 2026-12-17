using HRD.Messaging.Aws;
using HRD.Messaging.Inbox.Sqlite;
using HRD.Messaging.Kafka;
using HRD.Messaging.RabbitMq;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Xunit;

namespace HRD.Messaging.Tests;

public sealed class InboxStoreTests : IDisposable
{
    private readonly string _path = Path.Combine(Path.GetTempPath(), Guid.NewGuid() + ".db");
    private SqliteInboxStore Store => new($"Data Source={_path};Pooling=False");

    [Fact]
    public async Task Claim_complete_and_release_follow_the_token()
    {
        var store = Store;
        var claim = await store.ClaimAsync("orders", "m1", TimeSpan.FromMinutes(1), default);
        Assert.Equal(InboxStatus.Acquired, claim.Status);
        await Assert.ThrowsAsync<InboxLeaseLostException>(() => store.CompleteAsync("orders", "m1", "other-token", default));
        await Assert.ThrowsAsync<InboxLeaseLostException>(() => store.ReleaseAsync("orders", "m1", "other-token", default));
        await store.CompleteAsync("orders", "m1", claim.Token!, default);
        var duplicate = await store.ClaimAsync("orders", "m1", TimeSpan.FromMinutes(1), default);
        Assert.Equal(InboxStatus.Completed, duplicate.Status);
        await Assert.ThrowsAsync<InboxLeaseLostException>(() => store.ReleaseAsync("orders", "m1", claim.Token!, default));
    }

    [Fact]
    public async Task Release_allows_the_same_message_to_be_claimed_again()
    {
        var store = Store;
        var claim = await store.ClaimAsync("orders", "m1", TimeSpan.FromMinutes(1), default);
        await store.ReleaseAsync("orders", "m1", claim.Token!, default);
        var again = await store.ClaimAsync("orders", "m1", TimeSpan.FromMinutes(1), default);
        Assert.Equal(InboxStatus.Acquired, again.Status);
        Assert.NotEqual(claim.Token, again.Token);
    }

    [Fact]
    public async Task Expired_lease_can_be_replaced_and_the_old_token_cannot_complete()
    {
        var store = Store;
        var first = await store.ClaimAsync("orders", "m1", TimeSpan.FromMilliseconds(80), default);
        await Task.Delay(200);
        var second = await store.ClaimAsync("orders", "m1", TimeSpan.FromMinutes(1), default);
        Assert.Equal(InboxStatus.Acquired, second.Status);
        await Assert.ThrowsAsync<InboxLeaseLostException>(() => store.CompleteAsync("orders", "m1", first.Token!, default));
        await store.CompleteAsync("orders", "m1", second.Token!, default);
    }

    [Fact]
    public async Task Completed_row_is_not_reclaimed_after_the_lease_expires()
    {
        var store = Store;
        var claim = await store.ClaimAsync("orders", "m1", TimeSpan.FromMilliseconds(80), default);
        await store.CompleteAsync("orders", "m1", claim.Token!, default);
        await Task.Delay(200);
        var again = await store.ClaimAsync("orders", "m1", TimeSpan.FromMinutes(1), default);
        Assert.Equal(InboxStatus.Completed, again.Status);
    }

    [Fact]
    public async Task Concurrent_claims_for_one_message_have_a_single_winner()
    {
        var store = Store;
        var claims = await Task.WhenAll(Enumerable.Range(0, 24).Select(_ =>
            store.ClaimAsync("orders", "same", TimeSpan.FromMinutes(1), default)));
        Assert.Equal(1, claims.Count(claim => claim.Status == InboxStatus.Acquired));
        Assert.All(claims.Where(claim => claim.Status != InboxStatus.Acquired), claim =>
            Assert.Equal(InboxStatus.Busy, claim.Status));
    }

    [Fact]
    public async Task Concurrent_claims_for_different_messages_all_succeed()
    {
        var store = Store;
        var claims = await Task.WhenAll(Enumerable.Range(0, 24).Select(index =>
            store.ClaimAsync("orders", "m" + index, TimeSpan.FromMinutes(1), default)));
        Assert.All(claims, claim => Assert.Equal(InboxStatus.Acquired, claim.Status));
    }

    public void Dispose()
    {
        foreach (var suffix in new[] { "", "-wal", "-shm" })
        {
            var candidate = _path + suffix;
            if (File.Exists(candidate)) File.Delete(candidate);
        }
    }
}

public sealed class ConfigurationTests
{
    [Theory]
    [InlineData("", "main", "hospital", "dlq", 4, 60, 30)]
    [InlineData("consumer", "same", "same", "dlq", 4, 60, 30)]
    [InlineData("consumer", "main", "hospital", "dlq", 0, 60, 30)]
    [InlineData("consumer", "main", "hospital", "dlq", 101, 60, 30)]
    [InlineData("consumer", "main", "hospital", "dlq", 4, 0, 30)]
    [InlineData("consumer", "main", "hospital", "dlq", 4, 901, 30)]
    [InlineData("consumer", "main", "hospital", "dlq", 4, 60, 29)]
    public void Invalid_routes_are_rejected(string consumer, string main, string hospital, string deadLetter,
        int attempts, int delay, int lease)
    {
        var route = new RouteOptions
        {
            ConsumerName = consumer, Main = main, Hospital = hospital, DeadLetter = deadLetter,
            MaxAttempts = attempts, DelaySeconds = delay, InboxLeaseSeconds = lease
        };
        Assert.Throws<ArgumentException>(() => route.Validate());
    }

    [Fact]
    public void Provider_options_reject_missing_or_unsafe_values()
    {
        Assert.Throws<ArgumentException>(() => new RabbitMqOptions { Uri = "http://localhost" }.Validate());
        Assert.Throws<ArgumentException>(() => new RabbitMqOptions { Uri = "amqp://localhost", PrefetchCount = 0 }.Validate());
        Assert.Throws<ArgumentException>(() => new KafkaOptions().Validate());
        Assert.Throws<ArgumentException>(() => new AwsMessagingOptions { VisibilityTimeoutSeconds = 5 }.Validate());
        Assert.Throws<ArgumentException>(() => new AwsMessagingOptions { ServiceUrl = "ftp://localhost" }.Validate());
        var valid = new RabbitMqOptions { Uri = "amqps://localhost:5671" };
        valid.Validate();
    }

    [Fact]
    public async Task Publisher_preserves_message_id_type_and_partition_key()
    {
        var transport = new ScriptedTransport();
        var route = ValidRoute();
        var publisher = new MessagePublisher(transport, route);
        await publisher.PublishAsync("order", "event-9", "corr", "key");
        var published = Assert.Single(transport.Published);
        Assert.Equal(route.Main, published.Destination);
        Assert.Equal("key", published.Key);
        var envelope = Wire.Parse(published.Body);
        Assert.Equal("event-9", envelope.MessageId);
        Assert.Equal(route.MessageType, envelope.MessageType);
        Assert.Equal("corr", envelope.CorrelationId);
        Assert.Equal(1, envelope.Attempt);
    }

    [Fact]
    public void Registration_rejects_an_unknown_route_and_a_missing_provider()
    {
        var services = new ServiceCollection();
        var messaging = services.AddHrdMessaging(MessagingConfiguration());
        Assert.Throws<InvalidOperationException>(() => messaging.AddPublisher<string>("missing"));
        Assert.Throws<InvalidOperationException>(() => messaging.AddConsumer<string, StringHandler>("orders"));
    }

    [Fact]
    public void Registration_rejects_an_invalid_route()
    {
        var values = RouteValues("orders");
        values["Routes:orders:Hospital"] = values["Routes:orders:Main"];
        var messaging = new ServiceCollection().AddHrdMessaging(Config(values)).AddTransport("Fake", _ => new ScriptedTransport());
        Assert.Throws<ArgumentException>(() => messaging.AddPublisher<string>("orders"));
    }

    [Fact]
    public async Task Startup_requires_an_inbox_for_consumers()
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders();
        builder.Services.AddHrdMessaging(Config(RouteValues("orders")))
            .AddTransport("Fake", _ => new ScriptedTransport())
            .AddConsumer<string, StringHandler>("orders");
        using var host = builder.Build();
        var failure = await Record.ExceptionAsync(() => host.StartAsync());
        Assert.IsType<InvalidOperationException>(Unwrap(failure));
    }

    [Fact]
    public async Task Named_routes_scope_handlers_and_publish_independently()
    {
        var path = Path.Combine(Path.GetTempPath(), Guid.NewGuid() + ".db");
        try
        {
            var orders = new ScriptedTransport();
            var billing = new ScriptedTransport();
            orders.Deliveries.Add(Envelope("orders.v1", "o-1", "one"));
            orders.Deliveries.Add(Envelope("orders.v1", "o-3", "two"));
            billing.Deliveries.Add(Envelope("billing.v1", "b-1", 7));
            var values = RouteValues("orders", "orders.v1");
            foreach (var entry in RouteValues("billing", "billing.v1")) values[entry.Key] = entry.Value;
            foreach (var entry in RouteValues("audit", "orders.v1")) values[entry.Key] = entry.Value;
            var builder = Host.CreateApplicationBuilder();
            builder.Logging.ClearProviders();
            var messaging = builder.Services
                .AddHrdMessaging(Config(values))
                .AddSqliteInbox($"Data Source={path};Pooling=False")
                .AddTransport("Fake", _ => orders)
                .AddTransport("Billing", _ => billing);
            messaging.AddConsumer<string, ScopeHandler>("orders");
            messaging.AddConsumer<int, IntHandler>("billing");
            messaging.AddPublisher<string>("audit");
            builder.Services.AddSingleton<ProbeState>();
            builder.Services.AddScoped<ScopeProbe>();
            using var host = builder.Build();
            await host.StartAsync();
            var state = host.Services.GetRequiredService<ProbeState>();
            await state.Orders.Task.WaitAsync(TimeSpan.FromSeconds(10));
            await state.Billing.Task.WaitAsync(TimeSpan.FromSeconds(10));
            var publisher = host.Services.GetRequiredKeyedService<IMessagePublisher<string>>("orders");
            await publisher.PublishAsync("again", "o-2");
            await host.StopAsync();
            Assert.Equal(["o-1", "o-3"], state.OrderIds);
            Assert.Equal([7], state.BillingValues);
            Assert.Equal(2, state.ScopeIds.Distinct().Count());
            Assert.Contains(orders.Published, item => item.Body.Contains("o-2", StringComparison.Ordinal));
            var ambiguous = await Record.ExceptionAsync(() => host.Services.GetRequiredService<IMessagePublisher<string>>().PublishAsync("x"));
            Assert.IsType<InvalidOperationException>(Unwrap(ambiguous));
        }
        finally
        {
            foreach (var suffix in new[] { "", "-wal", "-shm" })
            {
                var candidate = path + suffix;
                if (File.Exists(candidate)) File.Delete(candidate);
            }
        }
    }

    [Fact]
    public async Task Topology_validation_failure_stops_startup()
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders();
        builder.Services.AddHrdMessaging(Config(RouteValues("orders")))
            .AddInbox(new MemoryInbox())
            .AddTransport("Fake", _ => new ScriptedTransport { TopologyFails = true })
            .AddPublisher<string>("orders");
        using var host = builder.Build();
        await Assert.ThrowsAsync<TopologyValidationException>(() => host.StartAsync());
    }

    private static Exception Unwrap(Exception? exception) =>
        exception is AggregateException aggregate ? aggregate.GetBaseException() : exception ?? throw new InvalidOperationException("Expected an exception.");

    private static RouteOptions ValidRoute() => new()
    {
        ConsumerName = "orders", MessageType = "orders.order-placed.v1",
        Main = "main", Hospital = "hospital", DeadLetter = "dlq",
        MaxAttempts = 3, DelaySeconds = 30, InboxLeaseSeconds = 30
    };

    private static Dictionary<string, string?> RouteValues(string name, string? messageType = "orders.order-placed.v1") => new()
    {
        [$"Routes:{name}:Provider"] = name == "billing" ? "Billing" : "Fake",
        [$"Routes:{name}:ConsumerName"] = name,
        [$"Routes:{name}:MessageType"] = messageType,
        [$"Routes:{name}:Main"] = name + "-main",
        [$"Routes:{name}:Hospital"] = name + "-hospital",
        [$"Routes:{name}:DeadLetter"] = name + "-dlq",
        [$"Routes:{name}:MaxAttempts"] = "3",
        [$"Routes:{name}:DelaySeconds"] = "30",
        [$"Routes:{name}:InboxLeaseSeconds"] = "30"
    };

    private static IConfiguration Config(Dictionary<string, string?> values) =>
        new ConfigurationBuilder().AddInMemoryCollection(values).Build();

    private static IConfiguration MessagingConfiguration() => Config([]);

    private static string Envelope<T>(string messageType, string id, T payload) =>
        Wire.Serialize(MessageEnvelope.Create(payload, id, messageType: messageType));

    private sealed class StringHandler : IMessageHandler<string>
    {
        public Task HandleAsync(string message, MessageEnvelope envelope, CancellationToken cancellationToken) => Task.CompletedTask;
    }

    private sealed class ScopeProbe
    {
        public Guid Id { get; } = Guid.NewGuid();
    }

    private sealed class ProbeState
    {
        public List<string> OrderIds { get; } = [];
        public List<int> BillingValues { get; } = [];
        public List<Guid> ScopeIds { get; } = [];
        public TaskCompletionSource Orders { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource Billing { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class ScopeHandler(ScopeProbe probe, ProbeState state) : IMessageHandler<string>
    {
        public Task HandleAsync(string message, MessageEnvelope envelope, CancellationToken cancellationToken)
        {
            state.ScopeIds.Add(probe.Id);
            state.OrderIds.Add(envelope.MessageId);
            if (state.OrderIds.Count >= 2) state.Orders.TrySetResult();
            return Task.CompletedTask;
        }
    }

    private sealed class IntHandler(ProbeState state) : IMessageHandler<int>
    {
        public Task HandleAsync(int message, MessageEnvelope envelope, CancellationToken cancellationToken)
        {
            state.BillingValues.Add(message);
            state.Billing.TrySetResult();
            return Task.CompletedTask;
        }
    }

    private sealed class MemoryInbox : IInboxStore
    {
        public Task<InboxClaim> ClaimAsync(string consumer, string messageId, TimeSpan lease, CancellationToken ct) =>
            Task.FromResult(new InboxClaim(InboxStatus.Acquired, "token"));
        public Task CompleteAsync(string consumer, string messageId, string token, CancellationToken ct) => Task.CompletedTask;
        public Task ReleaseAsync(string consumer, string messageId, string token, CancellationToken ct) => Task.CompletedTask;
    }

    private sealed class ScriptedTransport : IMessageTransport, ITransportAccessor, ITopologyValidator
    {
        public List<string> Deliveries { get; } = [];
        public List<(string Destination, string Body, string? Key)> Published { get; } = [];
        public bool TopologyFails { get; init; }
        public string ProviderName => "Fake";
        public bool Enabled => TopologyFails;
        public ValueTask<IMessageTransport> GetAsync(CancellationToken cancellationToken) => new(this);
        public Task ValidateAsync(RouteOptions route, CancellationToken cancellationToken) =>
            TopologyFails ? Task.FromException(new TopologyValidationException("missing destination")) : Task.CompletedTask;
        public Task PublishAsync(string destination, string body, string? key, CancellationToken ct)
        {
            Published.Add((destination, body, key));
            return Task.CompletedTask;
        }
        public Task PublishRetryAsync(RouteOptions route, MessageEnvelope message, CancellationToken ct) =>
            PublishAsync(route.Hospital, Wire.Serialize(message), message.MessageId, ct);
        public async Task ConsumeMainAsync(RouteOptions route, Func<string, CancellationToken, Task> process, CancellationToken ct)
        {
            foreach (var body in Deliveries.ToArray())
            {
                ct.ThrowIfCancellationRequested();
                await process(body, ct);
            }
            await Task.Delay(Timeout.Infinite, ct);
        }
        public Task RunHospitalAsync(RouteOptions route, CancellationToken ct) => Task.Delay(Timeout.Infinite, ct);
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}
