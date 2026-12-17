using Amazon;
using Amazon.Runtime;
using Amazon.SimpleNotificationService;
using Amazon.SQS;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace HRD.Messaging.Aws;

public sealed class AwsMessagingOptions
{
    public string Region { get; set; } = "us-east-1";
    public string? ServiceUrl { get; set; }
    public int VisibilityTimeoutSeconds { get; set; } = 180;
    public bool ValidateTopology { get; set; } = true;

    public void Validate()
    {
        if (string.IsNullOrWhiteSpace(Region))
            throw new ArgumentException("Aws:Region is required.");
        if (VisibilityTimeoutSeconds is < 30 or > 43200)
            throw new ArgumentException("Aws:VisibilityTimeoutSeconds must be between 30 and 43200.");
        if (!string.IsNullOrWhiteSpace(ServiceUrl) &&
            (!Uri.TryCreate(ServiceUrl, UriKind.Absolute, out var uri) || uri.Scheme is not ("http" or "https")))
            throw new ArgumentException("Aws:ServiceUrl must be an absolute http or https URL when it is set.");
    }
}

public static class SqsServiceCollectionExtensions
{
    public static IMessagingBuilder AddSqs(this IMessagingBuilder builder, Action<AwsMessagingOptions>? configure = null)
    {
        var options = Bind(builder);
        configure?.Invoke(options);
        options.Validate();
        builder.Services.AddSingleton(options);
        builder.Services.AddSingleton<IAmazonSQS>(_ => CreateSqs(options));
        builder.Services.AddSingleton(services => new SqsTransport(
            services.GetRequiredService<IAmazonSQS>(),
            options.VisibilityTimeoutSeconds,
            logger: services.GetService<ILogger<SqsTransport>>()));
        builder.Services.AddSingleton<SqsTransportAccessor>();
        return builder.AddTransport("Aws", services => services.GetRequiredService<SqsTransportAccessor>(), ValidateRoute);
    }

    public static IMessagingBuilder AddSns(this IMessagingBuilder builder, Action<AwsMessagingOptions>? configure = null)
    {
        var options = Bind(builder);
        configure?.Invoke(options);
        options.Validate();
        if (builder.Services.All(descriptor => descriptor.ServiceType != typeof(AwsMessagingOptions)))
            builder.Services.AddSingleton(options);
        builder.Services.AddSingleton<IAmazonSimpleNotificationService>(_ => CreateSns(options));
        builder.Services.AddSingleton<SnsPublisher>();
        return builder;
    }

    private static AwsMessagingOptions Bind(IMessagingBuilder builder)
    {
        var section = builder.Configuration.GetSection("Aws");
        return section.Get<AwsMessagingOptions>() ?? new AwsMessagingOptions();
    }

    private static void ValidateRoute(RouteOptions route)
    {
        foreach (var queue in new[] { route.Main, route.Hospital, route.DeadLetter })
        {
            if (!Uri.TryCreate(queue, UriKind.Absolute, out var uri) || uri.Scheme is not ("http" or "https"))
                throw new ArgumentException($"SQS destination '{queue}' must be an absolute queue URL.");
            if (queue.EndsWith(".fifo", StringComparison.OrdinalIgnoreCase))
                throw new NotSupportedException("SQS FIFO queues are not supported.");
        }
    }

    private static AmazonSQSClient CreateSqs(AwsMessagingOptions options) =>
        new(CreateConfig<AmazonSQSConfig>(options));

    private static AmazonSimpleNotificationServiceClient CreateSns(AwsMessagingOptions options) =>
        new(CreateConfig<AmazonSimpleNotificationServiceConfig>(options));

    private static TConfig CreateConfig<TConfig>(AwsMessagingOptions options) where TConfig : ClientConfig, new()
    {
        var config = new TConfig { RegionEndpoint = RegionEndpoint.GetBySystemName(options.Region) };
        if (!string.IsNullOrWhiteSpace(options.ServiceUrl))
        {
            config.ServiceURL = options.ServiceUrl;
            config.UseHttp = options.ServiceUrl.StartsWith("http://", StringComparison.OrdinalIgnoreCase);
        }
        return config;
    }
}

internal sealed class SqsTransportAccessor(SqsTransport transport, AwsMessagingOptions options)
    : ITransportAccessor, ITopologyValidator
{
    public string ProviderName => "Aws";
    public bool Enabled => options.ValidateTopology;
    public ValueTask<IMessageTransport> GetAsync(CancellationToken cancellationToken) => new(transport);

    public Task ValidateAsync(RouteOptions route, CancellationToken cancellationToken) =>
        transport.EnsureQueuesAsync(route, cancellationToken);
}
