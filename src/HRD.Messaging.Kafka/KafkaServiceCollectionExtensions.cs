using Confluent.Kafka;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace HRD.Messaging.Kafka;

public sealed class KafkaOptions
{
    public string GroupId { get; set; } = "";
    public bool ValidateTopology { get; set; } = true;
    public ProducerConfig Producer { get; set; } = new();
    public ConsumerConfig Consumer { get; set; } = new();

    public void Validate()
    {
        if (string.IsNullOrWhiteSpace(GroupId))
            throw new ArgumentException("Kafka:GroupId is required.");
        if (string.IsNullOrWhiteSpace(Producer.BootstrapServers))
            throw new ArgumentException("Kafka:Producer:BootstrapServers is required.");
        if (string.IsNullOrWhiteSpace(Consumer.BootstrapServers))
            throw new ArgumentException("Kafka:Consumer:BootstrapServers is required.");
    }
}

public static class KafkaServiceCollectionExtensions
{
    public static IMessagingBuilder AddKafka(this IMessagingBuilder builder, Action<KafkaOptions>? configure = null)
    {
        var options = Bind(builder.Configuration.GetSection("Kafka"));
        configure?.Invoke(options);
        options.Validate();
        builder.Services.AddSingleton(options);
        builder.Services.AddSingleton(services => new KafkaTransportAccessor(options, services.GetService<ILogger<KafkaTransport>>()));
        return builder.AddTransport("Kafka", services => services.GetRequiredService<KafkaTransportAccessor>());
    }

    private static KafkaOptions Bind(IConfiguration section)
    {
        var options = new KafkaOptions
        {
            GroupId = section["GroupId"] ?? "",
            ValidateTopology = section.GetValue("ValidateTopology", true)
        };
        var producer = section.GetSection("Producer").Get<ProducerConfig>();
        var consumer = section.GetSection("Consumer").Get<ConsumerConfig>();
        if (producer is not null) options.Producer = producer;
        if (consumer is not null) options.Consumer = consumer;
        return options;
    }
}

internal sealed class KafkaTransportAccessor(KafkaOptions options, ILogger<KafkaTransport>? logger)
    : ITransportAccessor, ITopologyValidator, IAsyncDisposable
{
    private readonly KafkaTransport _transport = new(options.Producer, () => options.Consumer, options.GroupId, logger);
    private int _disposed;

    public string ProviderName => "Kafka";
    public bool Enabled => options.ValidateTopology;
    public ValueTask<IMessageTransport> GetAsync(CancellationToken cancellationToken) => new(_transport);

    public Task ValidateAsync(RouteOptions route, CancellationToken cancellationToken)
    {
        _transport.EnsureTopics(route);
        return Task.CompletedTask;
    }

    public ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 1) return ValueTask.CompletedTask;
        return _transport.DisposeAsync();
    }
}
