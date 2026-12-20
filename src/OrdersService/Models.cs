namespace VyshMarket.OrdersService;

public record CreateOrderRequest(decimal Amount, string? Description);

public record OrderDto(Guid Id, string UserId, decimal Amount, string Description, string Status);
