using System.Text.Json;
using Npgsql;
using VyshMarket.Common;

namespace VyshMarket.PaymentsService;

/// <summary>
/// Transactional Inbox, часть 1: сохраняем пришедшую задачу в БД и только потом ack-аем сообщение.
/// Повторная доставка с тем же message_id игнорируется (ON CONFLICT DO NOTHING).
/// </summary>
public sealed class InboxConsumer(
    RabbitMqConnectionProvider provider,
    NpgsqlDataSource db,
    ILogger<InboxConsumer> logger) : QueueConsumer(provider, logger)
{
    protected override string Queue => Queues.PaymentTasks;

    protected override async Task HandleAsync(Guid messageId, byte[] body, CancellationToken ct)
    {
        var json = System.Text.Encoding.UTF8.GetString(body);
        var task = JsonSerializer.Deserialize<PaymentRequested>(json)
                   ?? throw new PoisonMessageException("пустое сообщение");

        // Невалидная задача не должна попасть в inbox: там она бы бесконечно роняла пачку InboxProcessor.
        if (task.OrderId == Guid.Empty)
            throw new PoisonMessageException("нет OrderId");
        if (string.IsNullOrWhiteSpace(task.UserId))
            throw new PoisonMessageException("нет UserId");
        if (!Money.IsValid(task.Amount))
            throw new PoisonMessageException($"некорректная сумма {task.Amount}");

        await using var cmd = db.CreateCommand(
            "INSERT INTO inbox(message_id, order_id, payload) VALUES (@m, @o, @p) ON CONFLICT (message_id) DO NOTHING");
        cmd.Parameters.AddWithValue("m", messageId);
        cmd.Parameters.AddWithValue("o", task.OrderId);
        cmd.Parameters.AddWithValue("p", json);
        await cmd.ExecuteNonQueryAsync(ct);
    }
}
