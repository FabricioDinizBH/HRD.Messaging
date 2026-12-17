using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace HRD.Messaging;

public interface IMessagingBuilder
{
    IServiceCollection Services { get; }
    IConfiguration Configuration { get; }
}

public static class MessagingServiceCollectionExtensions
{
    /// <summary>
    /// Registers the messaging host. <paramref name="configuration"/> is the Messaging section,
    /// not the application root. Register a provider, then routes.
    /// </summary>
    public static IMessagingBuilder AddHrdMessaging(this IServiceCollection services, IConfiguration configuration)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configuration);
        var state = new MessagingBuilderState();
        services.AddSingleton(state);
        services.TryAddSingleton<IFailureClassifier, DefaultFailureClassifier>();
        services.AddHostedService(sp => new MessagingStartupValidator(sp.GetRequiredService<MessagingBuilderState>(), sp));
        services.AddHostedService(sp => new MessagingConsumerHost(
            sp.GetRequiredService<MessagingBuilderState>(), sp, sp.GetRequiredService<ILogger<MessagingConsumerHost>>()));
        return new MessagingBuilder(services, configuration, state);
    }

    public static IMessagingBuilder AddConsumer<TMessage, THandler>(this IMessagingBuilder builder, string routeName)
        where THandler : class, IMessageHandler<TMessage>
    {
        var registration = Bind(builder, routeName);
        if (registration.Consumes)
            throw new InvalidOperationException($"Consumer for route '{routeName}' is already registered.");
        registration.Consumes = true;
        builder.Services.AddScoped<THandler>();
        var options = registration.Options;
        var provider = registration.Provider;
        State(builder).Consumers.Add(new ConsumerBinding
        {
            Name = registration.Name,
            Provider = provider,
            Route = options,
            Run = (services, transport, ct) =>
            {
                var handler = new ScopedMessageHandler<TMessage, THandler>(services.GetRequiredService<IServiceScopeFactory>());
                return ConsumerRunner.RunAsync(options, transport, services.GetRequiredService<IInboxStore>(), handler, ct,
                    services.GetRequiredService<IFailureClassifier>());
            }
        });
        RegisterPublisher<TMessage>(builder, registration);
        return builder;
    }

    public static IMessagingBuilder AddPublisher<TMessage>(this IMessagingBuilder builder, string routeName)
    {
        RegisterPublisher<TMessage>(builder, Bind(builder, routeName));
        return builder;
    }

    /// <summary>Registers a custom provider. Built-in providers call this with their own accessor.</summary>
    public static IMessagingBuilder AddTransport(this IMessagingBuilder builder, string providerName,
        Func<IServiceProvider, ITransportAccessor> factory, Action<RouteOptions>? validateRoute = null)
    {
        ArgumentNullException.ThrowIfNull(factory);
        var canonical = CanonicalProvider(providerName);
        var state = State(builder);
        if (!state.Providers.Add(canonical))
            throw new InvalidOperationException($"Provider '{canonical}' is already registered.");
        if (validateRoute is not null)
            state.RouteRules[canonical] = validateRoute;
        builder.Services.AddKeyedSingleton<ITransportAccessor>(canonical, (services, _) => factory(services));
        return builder;
    }

    public static IMessagingBuilder AddInbox<TInbox>(this IMessagingBuilder builder)
        where TInbox : class, IInboxStore
    {
        if (!State(builder).InboxRegistered)
        {
            builder.Services.AddSingleton<IInboxStore, TInbox>();
            State(builder).InboxRegistered = true;
        }
        else
        {
            throw new InvalidOperationException("An inbox is already registered.");
        }
        return builder;
    }

    public static IMessagingBuilder AddInbox(this IMessagingBuilder builder, IInboxStore inbox)
    {
        ArgumentNullException.ThrowIfNull(inbox);
        if (!State(builder).InboxRegistered)
        {
            builder.Services.AddSingleton(inbox);
            State(builder).InboxRegistered = true;
        }
        else
        {
            throw new InvalidOperationException("An inbox is already registered.");
        }
        return builder;
    }

    internal static string CanonicalProvider(string provider)
    {
        if (string.IsNullOrWhiteSpace(provider))
            throw new ArgumentException("A messaging provider is required.");
        return provider.Trim().ToLowerInvariant() switch
        {
            "rabbitmq" => "RabbitMq",
            "kafka" => "Kafka",
            "aws" or "sqs" => "Aws",
            _ => provider.Trim()
        };
    }

    private static RouteRegistration Bind(IMessagingBuilder builder, string routeName)
    {
        if (string.IsNullOrWhiteSpace(routeName))
            throw new ArgumentException("Route name is required.", nameof(routeName));
        var state = State(builder);
        if (state.Routes.FirstOrDefault(route => route.Name.Equals(routeName, StringComparison.Ordinal)) is { } existing)
            return existing;

        var section = builder.Configuration.GetSection($"Routes:{routeName}");
        if (!section.Exists())
            throw new InvalidOperationException($"Messaging route '{routeName}' is not configured.");
        var dto = section.Get<RouteDto>() ?? throw new InvalidOperationException($"Messaging route '{routeName}' could not be bound.");
        var options = dto.ToOptions();
        options.Validate();
        var provider = CanonicalProvider(dto.Provider);
        if (!state.Providers.Contains(provider))
            throw new InvalidOperationException($"Register provider '{provider}' before route '{routeName}'.");
        if (state.RouteRules.TryGetValue(provider, out var rule))
            rule(options);

        var registration = new RouteRegistration
        {
            Name = routeName,
            Provider = provider,
            Options = options
        };
        state.Routes.Add(registration);
        return registration;
    }

    private static MessagingBuilderState State(IMessagingBuilder builder) =>
        builder is MessagingBuilder typed
            ? typed.State
            : throw new InvalidOperationException("The messaging builder was not created by AddHrdMessaging.");

    private static void RegisterPublisher<TMessage>(IMessagingBuilder builder, RouteRegistration registration)
    {
        if (!registration.Publishes)
        {
            registration.Publishes = true;
            builder.Services.AddKeyedSingleton<IMessagePublisher<TMessage>>(registration.Name, (services, _) =>
                new TransportMessagePublisher<TMessage>(
                    services.GetRequiredKeyedService<ITransportAccessor>(registration.Provider), registration.Options));
        }

        var publishers = State(builder).PublisherRoutes;
        if (!publishers.TryGetValue(typeof(TMessage), out var names))
        {
            names = [];
            publishers[typeof(TMessage)] = names;
            builder.Services.AddSingleton<IMessagePublisher<TMessage>>(services =>
            {
                var routes = services.GetRequiredService<MessagingBuilderState>().PublisherRoutes[typeof(TMessage)];
                if (routes.Count != 1)
                    throw new InvalidOperationException(
                        $"'{typeof(TMessage).Name}' is published on {routes.Count} routes ({string.Join(", ", routes)}). " +
                        "Inject the keyed IMessagePublisher<T> for the route.");
                return services.GetRequiredKeyedService<IMessagePublisher<TMessage>>(routes[0]);
            });
        }
        if (!names.Exists(name => name.Equals(registration.Name, StringComparison.Ordinal)))
            names.Add(registration.Name);
    }

    private sealed class RouteDto
    {
        public string Provider { get; set; } = "";
        public string ConsumerName { get; set; } = "";
        public string? MessageType { get; set; }
        public string Main { get; set; } = "";
        public string Hospital { get; set; } = "";
        public string DeadLetter { get; set; } = "";
        public int MaxAttempts { get; set; } = 4;
        public int DelaySeconds { get; set; } = 60;
        public int InboxLeaseSeconds { get; set; } = 300;

        public RouteOptions ToOptions() => new()
        {
            ConsumerName = ConsumerName,
            MessageType = MessageType,
            Main = Main,
            Hospital = Hospital,
            DeadLetter = DeadLetter,
            MaxAttempts = MaxAttempts,
            DelaySeconds = DelaySeconds,
            InboxLeaseSeconds = InboxLeaseSeconds
        };
    }

    private sealed class MessagingBuilder(IServiceCollection services, IConfiguration configuration, MessagingBuilderState state) : IMessagingBuilder
    {
        public IServiceCollection Services { get; } = services;
        public IConfiguration Configuration { get; } = configuration;
        public MessagingBuilderState State { get; } = state;
    }
}

internal sealed class MessagingBuilderState
{
    public List<RouteRegistration> Routes { get; } = [];
    public List<ConsumerBinding> Consumers { get; } = [];
    public HashSet<string> Providers { get; } = new(StringComparer.OrdinalIgnoreCase);
    public Dictionary<string, Action<RouteOptions>> RouteRules { get; } = new(StringComparer.OrdinalIgnoreCase);
    public Dictionary<Type, List<string>> PublisherRoutes { get; } = [];
    public bool InboxRegistered { get; set; }
}

internal sealed class RouteRegistration
{
    public required string Name { get; init; }
    public required string Provider { get; init; }
    public required RouteOptions Options { get; init; }
    public bool Consumes { get; set; }
    public bool Publishes { get; set; }
}

internal sealed class ConsumerBinding
{
    public required string Name { get; init; }
    public required string Provider { get; init; }
    public required RouteOptions Route { get; init; }
    public required Func<IServiceProvider, IMessageTransport, CancellationToken, Task> Run { get; init; }
}

internal sealed class TransportMessagePublisher<T>(ITransportAccessor transports, RouteOptions route) : IMessagePublisher<T>
{
    public async Task PublishAsync(T payload, string? messageId = null, string? correlationId = null,
        string? partitionKey = null, CancellationToken cancellationToken = default)
    {
        var transport = await transports.GetAsync(cancellationToken);
        await new MessagePublisher(transport, route).PublishAsync(payload, messageId, correlationId, partitionKey, cancellationToken);
    }
}

internal sealed class ScopedMessageHandler<TMessage, THandler>(IServiceScopeFactory scopes) : IMessageHandler<TMessage>
    where THandler : IMessageHandler<TMessage>
{
    public async Task HandleAsync(TMessage message, MessageEnvelope envelope, CancellationToken cancellationToken)
    {
        await using var scope = scopes.CreateAsyncScope();
        var handler = scope.ServiceProvider.GetRequiredService<THandler>();
        await handler.HandleAsync(message, envelope, cancellationToken);
    }
}

internal sealed class MessagingStartupValidator(MessagingBuilderState state, IServiceProvider services) : IHostedService
{
    public async Task StartAsync(CancellationToken cancellationToken)
    {
        if (state.Routes.Count == 0) return;
        if (state.Routes.Any(route => route.Consumes) && services.GetService<IInboxStore>() is null)
            throw new InvalidOperationException("Register an IInboxStore before starting messaging consumers. Call AddSqliteInbox or AddInbox.");

        foreach (var route in state.Routes)
        {
            var accessor = services.GetKeyedService<ITransportAccessor>(route.Provider)
                ?? throw new InvalidOperationException($"Provider '{route.Provider}' for route '{route.Name}' is not registered.");
            if (accessor is ITopologyValidator topology && topology.Enabled)
                await topology.ValidateAsync(route.Options, cancellationToken);
        }
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}

internal sealed class MessagingConsumerHost(
    MessagingBuilderState state, IServiceProvider services, ILogger<MessagingConsumerHost> logger) : IHostedService
{
    private readonly CancellationTokenSource _stop = new();
    private Task _running = Task.CompletedTask;

    public Task StartAsync(CancellationToken cancellationToken)
    {
        _running = Task.WhenAll(state.Consumers.Select(consumer => RunRouteAsync(consumer, _stop.Token)));
        return Task.CompletedTask;
    }

    public async Task StopAsync(CancellationToken cancellationToken)
    {
        await _stop.CancelAsync();
        try
        {
            await _running.WaitAsync(cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
        }
    }

    private async Task RunRouteAsync(ConsumerBinding binding, CancellationToken ct)
    {
        var delay = TimeSpan.FromSeconds(1);
        var accessor = services.GetRequiredKeyedService<ITransportAccessor>(binding.Provider);
        while (!ct.IsCancellationRequested)
        {
            var started = DateTimeOffset.UtcNow;
            try
            {
                logger.LogInformation("Messaging consumer {Route} is starting on {Provider}.", binding.Name, binding.Provider);
                var transport = await accessor.GetAsync(ct);
                await binding.Run(services, transport, ct);
                if (ct.IsCancellationRequested) return;
                logger.LogWarning("Messaging consumer {Route} returned without cancellation and will restart.", binding.Name);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                return;
            }
            catch (Exception ex)
            {
                if (ct.IsCancellationRequested) return;
                logger.LogWarning(ex, "Messaging consumer {Route} stopped ({FailureType}) and will retry in {DelaySeconds:0}s.",
                    binding.Name, ex.GetType().Name, delay.TotalSeconds);
                var jitter = TimeSpan.FromMilliseconds(Random.Shared.Next(0, 500));
                try { await Task.Delay(delay + jitter, ct); }
                catch (OperationCanceledException) when (ct.IsCancellationRequested) { return; }
                delay = DateTimeOffset.UtcNow - started > TimeSpan.FromSeconds(30)
                    ? TimeSpan.FromSeconds(1)
                    : TimeSpan.FromMilliseconds(Math.Min(delay.TotalMilliseconds * 2, 30_000));
            }
        }
    }
}
