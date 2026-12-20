using Microsoft.AspNetCore.Mvc;
using Npgsql;
using VyshMarket.Common;
using VyshMarket.PaymentsService;

var builder = WebApplication.CreateBuilder(args);

var db = NpgsqlDataSource.Create(builder.Configuration.GetConnectionString("Db")!);
builder.Services.AddSingleton(db);
builder.Services.AddRabbitMq(builder.Configuration);

builder.Services.AddHostedService<InboxConsumer>();     // Inbox, часть 1: очередь -> таблица inbox
builder.Services.AddHostedService<InboxProcessor>();    // Inbox, часть 2: обработка + запись в outbox
builder.Services.AddHostedService(sp => new OutboxDispatcher(   // Outbox: таблица -> очередь результатов
    sp.GetRequiredService<NpgsqlDataSource>(),
    sp.GetRequiredService<RabbitPublisher>(),
    Queues.PaymentResults,
    sp.GetRequiredService<ILogger<OutboxDispatcher>>()));

builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen();

var app = builder.Build();

await DbInitializer.RunAsync(db, Schema.Sql);

app.UseSwagger();
app.UseSwaggerUI();

const string UserHeader = "X-User-Id";

// 1) Создать счёт (не более одного счёта на пользователя)
app.MapPost("/accounts", async ([FromHeader(Name = UserHeader)] string? userId, NpgsqlDataSource ds) =>
{
    if (string.IsNullOrWhiteSpace(userId))
        return Results.BadRequest(new { error = $"Нужен заголовок {UserHeader}" });

    await using var cmd = ds.CreateCommand(
        "INSERT INTO accounts(user_id, balance) VALUES (@u, 0) ON CONFLICT (user_id) DO NOTHING");
    cmd.Parameters.AddWithValue("u", userId);

    return await cmd.ExecuteNonQueryAsync() == 1
        ? Results.Created("/accounts/balance", new AccountDto(userId, 0m))
        : Results.Conflict(new { error = "Счёт для этого пользователя уже существует" });
});

// 2) Пополнить счёт: атомарный UPDATE, параллельные пополнения не теряются
app.MapPost("/accounts/topup", async (
    [FromHeader(Name = UserHeader)] string? userId,
    TopUpRequest request,
    NpgsqlDataSource ds) =>
{
    if (string.IsNullOrWhiteSpace(userId))
        return Results.BadRequest(new { error = $"Нужен заголовок {UserHeader}" });
    if (!Money.IsValid(request.Amount))
        return Results.BadRequest(new { error = Money.Error });

    await using var cmd = ds.CreateCommand(
        "UPDATE accounts SET balance = balance + @a WHERE user_id = @u RETURNING balance");
    cmd.Parameters.AddWithValue("a", request.Amount);
    cmd.Parameters.AddWithValue("u", userId);

    object? balance;
    try
    {
        balance = await cmd.ExecuteScalarAsync();
    }
    catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.NumericValueOutOfRange)
    {
        return Results.Conflict(new { error = "Пополнение превысит максимально допустимый баланс" });
    }

    return balance is decimal b
        ? Results.Ok(new AccountDto(userId, b))
        : Results.NotFound(new { error = "Счёт не найден" });
});

// 3) Баланс
app.MapGet("/accounts/balance", async ([FromHeader(Name = UserHeader)] string? userId, NpgsqlDataSource ds) =>
{
    if (string.IsNullOrWhiteSpace(userId))
        return Results.BadRequest(new { error = $"Нужен заголовок {UserHeader}" });

    await using var cmd = ds.CreateCommand("SELECT balance FROM accounts WHERE user_id = @u");
    cmd.Parameters.AddWithValue("u", userId);

    var balance = await cmd.ExecuteScalarAsync();
    return balance is decimal b
        ? Results.Ok(new AccountDto(userId, b))
        : Results.NotFound(new { error = "Счёт не найден" });
});

app.Run();
