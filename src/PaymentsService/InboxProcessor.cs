using System.Text.Json;
using Npgsql;
using VyshMarket.Common;

namespace VyshMarket.PaymentsService;

/// <summary>
/// Transactional Inbox, часть 2: берёт необработанные задачи из inbox и в ОДНОЙ транзакции
/// списывает деньги, фиксирует итог в payments, кладёт событие в outbox и помечает задачу обработанной.
///
/// Гарантия effectively exactly once:
///  * inbox.message_id (PK) — дубль доставки одного сообщения не попадёт в inbox дважды;
///  * payments.order_id (PK) — даже если придёт другое сообщение на тот же заказ, второе списание невозможно;
///  * списание — атомарный UPDATE ... WHERE balance >= @amount (никаких read-modify-write).
/// </summary>
public sealed class InboxProcessor(NpgsqlDataSource db, ILogger<InboxProcessor> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            var handled = 0;
            try
            {
                handled = await ProcessBatchAsync(ct);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                logger.LogWarning(ex, "Inbox: ошибка обработки пачки, повторим");
            }

            if (handled == 0)
            {
                try { await Task.Delay(300, ct); } catch (OperationCanceledException) { break; }
            }
        }
    }

    private async Task<int> ProcessBatchAsync(CancellationToken ct)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);

        var pending = new List<(Guid MessageId, string Payload)>();
        await using (var select = new NpgsqlCommand(
            "SELECT message_id, payload FROM inbox WHERE processed_at IS NULL ORDER BY received_at LIMIT 20 FOR UPDATE SKIP LOCKED",
            conn, tx))
        await using (var reader = await select.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
                pending.Add((reader.GetGuid(0), reader.GetString(1)));
        }

        foreach (var (messageId, payload) in pending)
        {
            var task = JsonSerializer.Deserialize<PaymentRequested>(payload)!;
            await HandleTaskAsync(conn, tx, task, ct);

            await using var done = new NpgsqlCommand(
                "UPDATE inbox SET processed_at = now() WHERE message_id = @m", conn, tx);
            done.Parameters.AddWithValue("m", messageId);
            await done.ExecuteNonQueryAsync(ct);
        }

        await tx.CommitAsync(ct);
        return pending.Count;
    }

    private async Task HandleTaskAsync(NpgsqlConnection conn, NpgsqlTransaction tx, PaymentRequested task, CancellationToken ct)
    {
        // "Занимаем" заказ. Если строка уже есть (дубль/конкурент) — ничего не списываем и событие не шлём.
        // При конкурентной вставке второй INSERT ждёт коммита первого и получает 0 строк.
        await using (var claim = new NpgsqlCommand(
            "INSERT INTO payments(order_id, user_id, amount, success, reason) VALUES (@o, @u, @a, false, 'in progress') " +
            "ON CONFLICT (order_id) DO NOTHING", conn, tx))
        {
            claim.Parameters.AddWithValue("o", task.OrderId);
            claim.Parameters.AddWithValue("u", task.UserId);
            claim.Parameters.AddWithValue("a", task.Amount);
            if (await claim.ExecuteNonQueryAsync(ct) == 0)
            {
                logger.LogInformation("Заказ {OrderId} уже обработан, дубль проигнорирован", task.OrderId);
                return;
            }
        }

        bool success;
        string? reason = null;

        // Атомарное условное списание: баланс не уйдёт в минус и не "потеряет" параллельные операции.
        await using (var debit = new NpgsqlCommand(
            "UPDATE accounts SET balance = balance - @a WHERE user_id = @u AND balance >= @a", conn, tx))
        {
            debit.Parameters.AddWithValue("a", task.Amount);
            debit.Parameters.AddWithValue("u", task.UserId);
            success = await debit.ExecuteNonQueryAsync(ct) == 1;
        }

        if (!success)
        {
            await using var exists = new NpgsqlCommand("SELECT 1 FROM accounts WHERE user_id = @u", conn, tx);
            exists.Parameters.AddWithValue("u", task.UserId);
            reason = await exists.ExecuteScalarAsync(ct) is null ? "Account not found" : "Insufficient funds";
        }

        await using (var finish = new NpgsqlCommand(
            "UPDATE payments SET success = @s, reason = @r WHERE order_id = @o", conn, tx))
        {
            finish.Parameters.AddWithValue("s", success);
            finish.Parameters.AddWithValue("r", (object?)reason ?? DBNull.Value);
            finish.Parameters.AddWithValue("o", task.OrderId);
            await finish.ExecuteNonQueryAsync(ct);
        }

        var result = JsonSerializer.Serialize(new PaymentResult(task.OrderId, success, reason));
        await using (var outbox = new NpgsqlCommand("INSERT INTO outbox(id, payload) VALUES (@id, @p)", conn, tx))
        {
            outbox.Parameters.AddWithValue("id", Guid.NewGuid());
            outbox.Parameters.AddWithValue("p", result);
            await outbox.ExecuteNonQueryAsync(ct);
        }

        logger.LogInformation("Заказ {OrderId}: {Result}", task.OrderId, success ? "списано" : $"отказ ({reason})");
    }
}
