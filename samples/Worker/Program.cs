using HRD.Messaging;
using HRD.Messaging.Aws;
using HRD.Messaging.Inbox.Sqlite;
using HRD.Messaging.Kafka;
using HRD.Messaging.RabbitMq;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

var builder = Host.CreateApplicationBuilder(new HostApplicationBuilderSettings
{
    Args = args.Where(static arg => arg != "publish").ToArray(),
    ContentRootPath = AppContext.BaseDirectory
});
var section = builder.Configuration.GetRequiredSection("Messaging");
var provider = section["Provider"] ?? throw new InvalidOperationException("Messaging:Provider is required.");
var publishing = args.Contains("publish");

var messaging = builder.Services
    .AddHrdMessaging(section)
    .AddSqliteInbox();
switch (provider.Trim().ToLowerInvariant())
{
    case "rabbitmq": messaging.AddRabbitMq(); break;
    case "kafka": messaging.AddKafka(); break;
    case "aws":
        messaging.AddSqs();
        messaging.AddSns();
        break;
    default: throw new NotSupportedException($"Unknown messaging provider '{provider}'.");
}

if (publishing) messaging.AddPublisher<OrderPlaced>(provider);
else messaging.AddConsumer<OrderPlaced, OrderHandler>(provider);

using var host = builder.Build();
if (publishing)
{
    await host.StartAsync();
    try
    {
        var publisher = host.Services.GetRequiredService<IMessagePublisher<OrderPlaced>>();
        var id = Guid.NewGuid().ToString("N");
        await publisher.PublishAsync(new OrderPlaced(id, 125.50m), id);
        Console.WriteLine("Published " + id);
    }
    finally
    {
        await host.StopAsync();
    }
    return;
}

await host.RunAsync();

public sealed record OrderPlaced(string OrderId, decimal Amount);

public sealed class OrderHandler(ILogger<OrderHandler> logger) : IMessageHandler<OrderPlaced>
{
    public Task HandleAsync(OrderPlaced message, MessageEnvelope envelope, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        logger.LogInformation("Handling message {MessageId}; attempt {Attempt}", envelope.MessageId, envelope.Attempt);
        return Task.CompletedTask;
    }
}
