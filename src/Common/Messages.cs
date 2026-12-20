namespace VyshMarket.Common;

/// <summary>Задача на оплату заказа: Orders -> Payments.</summary>
public record PaymentRequested(Guid OrderId, string UserId, decimal Amount);

/// <summary>Результат оплаты: Payments -> Orders.</summary>
public record PaymentResult(Guid OrderId, bool Success, string? Reason);

public static class Money
{
    /// <summary>Верхняя граница одной суммы (колонки numeric(18, 2) вмещают до 10^16).</summary>
    public const decimal MaxAmount = 1_000_000_000m;

    public static bool IsValid(decimal amount) =>
        amount > 0 && amount <= MaxAmount && decimal.Round(amount, 2) == amount;

    public const string Error = "amount должен быть > 0, не больше 1 000 000 000 и иметь не более 2 знаков после запятой";
}

/// <summary>Сообщение, которое никогда не удастся обработать: отправляется в DLQ, а не возвращается в очередь.</summary>
public sealed class PoisonMessageException(string message) : Exception(message);

public static class Queues
{
    public const string PaymentTasks = "payments.tasks";
    public const string PaymentResults = "orders.payment-results";
}
