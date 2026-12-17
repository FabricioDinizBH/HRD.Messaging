using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;

namespace HRD.Messaging.RabbitMq;

public sealed class RabbitMqOptions
{
    public string Uri { get; set; } = "";
    public ushort PrefetchCount { get; set; } = 1;
    public bool ValidateTopology { get; set; } = true;
    public int RecoveryIntervalSeconds { get; set; } = 5;

    public void Validate()
    {
        if (!System.Uri.TryCreate(Uri, UriKind.Absolute, out var uri) || uri.Scheme is not ("amqp" or "amqps"))
            throw new ArgumentException("RabbitMq:Uri must be an absolute amqp or amqps URI.");
        if (PrefetchCount < 1)
            throw new ArgumentException("RabbitMq:PrefetchCount must be at least 1.");
        if (RecoveryIntervalSeconds is < 1 or > 60)
            throw new ArgumentException("RabbitMq:RecoveryIntervalSeconds must be between 1 and 60.");
    }
}

public static class RabbitMqServiceCollectionExtensions
{
    public static IMessagingBuilder AddRabbitMq(this IMessagingBuilder builder, Action<RabbitMqOptions>? configure = null)
    {
        var options = builder.Configuration.GetSection("RabbitMq").Get<RabbitMqOptions>() ?? new RabbitMqOptions();
        configure?.Invoke(options);
        options.Validate();
        builder.Services.AddSingleton(options);
        builder.Services.AddSingleton(services => new RabbitMqTransportAccessor(options, services.GetService<ILogger<RabbitMqTransport>>()));
        return builder.AddTransport("RabbitMq", services => services.GetRequiredService<RabbitMqTransportAccessor>());
    }
}

internal sealed class RabbitMqTransportAccessor(RabbitMqOptions options, ILogger<RabbitMqTransport>? logger)
    : ITransportAccessor, ITopologyValidator, IAsyncDisposable
{
    private readonly SemaphoreSlim _gate = new(1, 1);
    private RabbitMqTransport? _transport;
    private int _disposed;

    public string ProviderName => "RabbitMq";
    public bool Enabled => options.ValidateTopology;

    public async ValueTask<IMessageTransport> GetAsync(CancellationToken cancellationToken)
    {
        if (_transport is not null) return _transport;
        await _gate.WaitAsync(cancellationToken);
        try
        {
            if (_transport is not null) return _transport;
            var factory = new ConnectionFactory
            {
                Uri = new Uri(options.Uri),
                AutomaticRecoveryEnabled = true,
                TopologyRecoveryEnabled = true,
                NetworkRecoveryInterval = TimeSpan.FromSeconds(options.RecoveryIntervalSeconds),
                RequestedConnectionTimeout = TimeSpan.FromSeconds(10),
                ClientProvidedName = "hrd-messaging"
            };
            _transport = await RabbitMqTransport.ConnectAsync(factory, options.PrefetchCount, logger, cancellationToken);
            return _transport;
        }
        finally
        {
            _gate.Release();
        }
    }

    public async Task ValidateAsync(RouteOptions route, CancellationToken cancellationToken)
    {
        var transport = (RabbitMqTransport)await GetAsync(cancellationToken);
        await transport.EnsureQueuesAsync(route, cancellationToken);
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 1) return;
        if (_transport is not null) await _transport.DisposeAsync();
        _gate.Dispose();
    }
}
