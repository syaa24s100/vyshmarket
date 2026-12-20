namespace VyshMarket.PaymentsService;

public record TopUpRequest(decimal Amount);

public record AccountDto(string UserId, decimal Balance);
