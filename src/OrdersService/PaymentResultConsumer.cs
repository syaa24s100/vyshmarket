using System.Text.Json;
using Npgsql;
using VyshMarket.Common;

namespace VyshMarket.OrdersService;

/// <summary>
/// Принимает результат оплаты и обновляет статус заказа.
/// Обновление идемпотентно: переводим только из NEW, поэтому повторная доставка ничего не ломает.
/// </summary>
public sealed class PaymentResultConsumer(
    RabbitMqConnectionProvider provider,
    NpgsqlDataSource db,
    ILogger<PaymentResultConsumer> logger) : QueueConsumer(provider, logger)
{
    protected override string Queue => Queues.PaymentResults;

    protected override async Task HandleAsync(Guid messageId, byte[] body, CancellationToken ct)
    {
        var result = JsonSerializer.Deserialize<PaymentResult>(body)
                     ?? throw new PoisonMessageException("пустое сообщение");
        if (result.OrderId == Guid.Empty)
            throw new PoisonMessageException("нет OrderId");

        await using var cmd = db.CreateCommand(
            "UPDATE orders SET status = @s WHERE id = @id AND status = 'NEW'");
        cmd.Parameters.AddWithValue("s", result.Success ? "FINISHED" : "CANCELLED");
        cmd.Parameters.AddWithValue("id", result.OrderId);
        var updated = await cmd.ExecuteNonQueryAsync(ct);

        logger.LogInformation("Заказ {OrderId}: оплата {Result}{Note}", result.OrderId,
            result.Success ? "успешна" : $"не прошла ({result.Reason})",
            updated == 0 ? " [дубликат/уже обработано]" : "");
    }
}
