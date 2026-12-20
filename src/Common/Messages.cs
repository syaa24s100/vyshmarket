namespace VyshMarket.Common;

public record PaymentRequested(Guid OrderId, string UserId, decimal Amount);

public record PaymentResult(Guid OrderId, bool Success, string? Reason);

public static class Money
{
    public const decimal MaxAmount = 1_000_000_000m;

    public static bool IsValid(decimal amount) =>
        amount > 0 && amount <= MaxAmount && decimal.Round(amount, 2) == amount;

    public const string Error = "amount должен быть > 0, не больше 1 000 000 000 и иметь не более 2 знаков после запятой";
}

public sealed class PoisonMessageException(string message) : Exception(message);

public static class Queues
{
    public const string PaymentTasks = "payments.tasks";
    public const string PaymentResults = "orders.payment-results";
}
