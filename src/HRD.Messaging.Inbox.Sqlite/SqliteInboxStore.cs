using Microsoft.Data.Sqlite;

namespace HRD.Messaging.Inbox.Sqlite;

/// <summary>
/// Persistent local inbox keyed by consumer and message id.
/// Safe for one host. Multiple replicas need a shared database and lease fencing.
/// Completed rows are retained so duplicate deliveries stay idempotent; purge them
/// outside the replay horizon with your own retention job.
/// </summary>
public sealed class SqliteInboxStore(string connectionString) : IInboxStore
{
    public async Task<InboxClaim> ClaimAsync(string consumer, string messageId, TimeSpan lease, CancellationToken ct)
    {
        await using var connection = await OpenAsync(ct);
        await using var transaction = await connection.BeginTransactionAsync(ct);
        var now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        var token = Guid.NewGuid().ToString("N");
        await using var command = connection.CreateCommand();
        command.Transaction = (SqliteTransaction)transaction;
        command.CommandText = """
            INSERT INTO inbox(consumer, message_id, completed, token, lease_until)
            VALUES ($consumer, $id, 0, $token, $until)
            ON CONFLICT(consumer, message_id) DO UPDATE SET token = $token, lease_until = $until
            WHERE inbox.completed = 0 AND inbox.lease_until <= $now;
            """;
        Bind(command, consumer, messageId, token);
        command.Parameters.AddWithValue("$now", now);
        command.Parameters.AddWithValue("$until", now + (long)lease.TotalMilliseconds);
        if (await command.ExecuteNonQueryAsync(ct) == 1)
        {
            await transaction.CommitAsync(ct);
            return new InboxClaim(InboxStatus.Acquired, token);
        }

        await using var read = connection.CreateCommand();
        read.Transaction = (SqliteTransaction)transaction;
        read.CommandText = "SELECT completed FROM inbox WHERE consumer = $consumer AND message_id = $id";
        read.Parameters.AddWithValue("$consumer", consumer);
        read.Parameters.AddWithValue("$id", messageId);
        var result = await read.ExecuteScalarAsync(ct);
        await transaction.CommitAsync(ct);
        return new InboxClaim(AsInt64(result) == 1 ? InboxStatus.Completed : InboxStatus.Busy);
    }

    public Task CompleteAsync(string consumer, string messageId, string token, CancellationToken ct) =>
        MutateAsync(consumer, messageId, token, """
            UPDATE inbox SET completed = 1
            WHERE consumer = $consumer AND message_id = $id AND token = $token
              AND completed = 0 AND lease_until > $now;
            """, includeNow: true, ct);

    public Task ReleaseAsync(string consumer, string messageId, string token, CancellationToken ct) =>
        MutateAsync(consumer, messageId, token, """
            DELETE FROM inbox
            WHERE consumer = $consumer AND message_id = $id AND token = $token AND completed = 0;
            """, includeNow: false, ct);

    private async Task MutateAsync(string consumer, string messageId, string token, string sql, bool includeNow, CancellationToken ct)
    {
        await using var connection = await OpenAsync(ct);
        await using var command = connection.CreateCommand();
        command.CommandText = sql;
        Bind(command, consumer, messageId, token);
        if (includeNow)
            command.Parameters.AddWithValue("$now", DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());
        if (await command.ExecuteNonQueryAsync(ct) != 1)
            throw new InboxLeaseLostException();
    }

    private async Task<SqliteConnection> OpenAsync(CancellationToken ct)
    {
        var connection = new SqliteConnection(connectionString);
        try
        {
            await connection.OpenAsync(ct);
            await ExecuteAsync(connection, "PRAGMA busy_timeout = 5000;", ct);
            await ExecuteAsync(connection, "PRAGMA journal_mode = WAL;", ct);
            await ExecuteAsync(connection, "PRAGMA synchronous = NORMAL;", ct);
            await ExecuteAsync(connection, """
                CREATE TABLE IF NOT EXISTS inbox (
                  consumer TEXT NOT NULL,
                  message_id TEXT NOT NULL,
                  completed INTEGER NOT NULL,
                  token TEXT NOT NULL,
                  lease_until INTEGER NOT NULL,
                  PRIMARY KEY (consumer, message_id));
                """, ct);
            return connection;
        }
        catch
        {
            await connection.DisposeAsync();
            throw;
        }
    }

    private static async Task ExecuteAsync(SqliteConnection connection, string sql, CancellationToken ct)
    {
        await using var command = connection.CreateCommand();
        command.CommandText = sql;
        await command.ExecuteNonQueryAsync(ct);
    }

    private static void Bind(SqliteCommand command, string consumer, string messageId, string token)
    {
        command.Parameters.AddWithValue("$consumer", consumer);
        command.Parameters.AddWithValue("$id", messageId);
        command.Parameters.AddWithValue("$token", token);
    }

    private static long AsInt64(object? value) => value switch
    {
        long number => number,
        int number => number,
        _ => -1
    };
}
