using Microsoft.Extensions.DependencyInjection;

namespace HRD.Messaging.Inbox.Sqlite;

public static class SqliteServiceCollectionExtensions
{
    public static IMessagingBuilder AddSqliteInbox(this IMessagingBuilder builder, string? connectionString = null)
    {
        var configured = connectionString ?? builder.Configuration["Inbox:ConnectionString"];
        if (string.IsNullOrWhiteSpace(configured))
            throw new InvalidOperationException("Inbox:ConnectionString is required.");
        return builder.AddInbox(new SqliteInboxStore(configured));
    }
}
