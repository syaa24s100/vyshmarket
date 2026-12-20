using System.Text;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace VyshMarket.Common;

public static class DbInitializer
{
    /// <summary>Создаёт схему БД; ждёт, пока Postgres поднимется.</summary>
    public static async Task RunAsync(NpgsqlDataSource db, string sql)
    {
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                await using var cmd = db.CreateCommand(sql);
                await cmd.ExecuteNonQueryAsync();
                return;
            }
            catch (Exception) when (attempt < 30)
            {
                await Task.Delay(2000);
            }
        }
    }
}

/// <summary>
/// Transactional Outbox, вторая часть: читает неотправленные события из таблицы outbox и публикует в очередь.
/// FOR UPDATE SKIP LOCKED позволяет запускать несколько экземпляров сервиса без двойной отправки.
/// Если отправка упала — транзакция откатывается и событие будет отправлено повторно (at-least-once).
/// </summary>
public sealed class OutboxDispatcher(
    NpgsqlDataSource db,
    RabbitPublisher publisher,
    string queue,
    ILogger<OutboxDispatcher> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            var sent = 0;
            try
            {
                sent = await DispatchBatchAsync(ct);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                logger.LogWarning(ex, "Outbox -> {Queue}: ошибка отправки, повторим", queue);
            }

            if (sent == 0)
            {
                try { await Task.Delay(500, ct); } catch (OperationCanceledException) { break; }
            }
        }
    }

    private async Task<int> DispatchBatchAsync(CancellationToken ct)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);

        var rows = new List<(Guid Id, string Payload)>();
        await using (var select = new NpgsqlCommand(
            "SELECT id, payload FROM outbox WHERE sent_at IS NULL ORDER BY created_at LIMIT 50 FOR UPDATE SKIP LOCKED",
            conn, tx))
        await using (var reader = await select.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
                rows.Add((reader.GetGuid(0), reader.GetString(1)));
        }

        foreach (var (id, payload) in rows)
        {
            publisher.Publish(queue, id, Encoding.UTF8.GetBytes(payload));

            await using var mark = new NpgsqlCommand("UPDATE outbox SET sent_at = now() WHERE id = @id", conn, tx);
            mark.Parameters.AddWithValue("id", id);
            await mark.ExecuteNonQueryAsync(ct);
        }

        await tx.CommitAsync(ct);
        return rows.Count;
    }
}
