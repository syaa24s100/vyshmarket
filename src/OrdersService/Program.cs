using System.Text.Json;
using Microsoft.AspNetCore.Mvc;
using Npgsql;
using VyshMarket.Common;
using VyshMarket.OrdersService;

var builder = WebApplication.CreateBuilder(args);

var db = NpgsqlDataSource.Create(builder.Configuration.GetConnectionString("Db")!);
builder.Services.AddSingleton(db);
builder.Services.AddRabbitMq(builder.Configuration);

// Transactional Outbox: диспетчер публикует задачи на оплату из таблицы outbox в очередь payments.tasks
builder.Services.AddHostedService(sp => new OutboxDispatcher(
    sp.GetRequiredService<NpgsqlDataSource>(),
    sp.GetRequiredService<RabbitPublisher>(),
    Queues.PaymentTasks,
    sp.GetRequiredService<ILogger<OutboxDispatcher>>()));

// Приём результатов оплаты (идемпотентное обновление статуса, Inbox не нужен)
builder.Services.AddHostedService<PaymentResultConsumer>();

builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen();

var app = builder.Build();

await DbInitializer.RunAsync(db, Schema.Sql);

app.UseSwagger();
app.UseSwaggerUI();

const string UserHeader = "X-User-Id";

// 1) Создать заказ: заказ и задача на оплату пишутся в БД одной транзакцией (Transactional Outbox)
app.MapPost("/orders", async (
    [FromHeader(Name = UserHeader)] string? userId,
    CreateOrderRequest request,
    NpgsqlDataSource ds) =>
{
    if (string.IsNullOrWhiteSpace(userId))
        return Results.BadRequest(new { error = $"Нужен заголовок {UserHeader}" });
    if (!Money.IsValid(request.Amount))
        return Results.BadRequest(new { error = Money.Error });

    var orderId = Guid.NewGuid();

    await using var conn = await ds.OpenConnectionAsync();
    await using var tx = await conn.BeginTransactionAsync();

    await using (var insertOrder = new NpgsqlCommand(
        "INSERT INTO orders(id, user_id, amount, description, status) VALUES (@id, @u, @a, @d, 'NEW')", conn, tx))
    {
        insertOrder.Parameters.AddWithValue("id", orderId);
        insertOrder.Parameters.AddWithValue("u", userId);
        insertOrder.Parameters.AddWithValue("a", request.Amount);
        insertOrder.Parameters.AddWithValue("d", request.Description ?? "");
        await insertOrder.ExecuteNonQueryAsync();
    }

    var payload = JsonSerializer.Serialize(new PaymentRequested(orderId, userId, request.Amount));
    await using (var insertOutbox = new NpgsqlCommand(
        "INSERT INTO outbox(id, payload) VALUES (@id, @p)", conn, tx))
    {
        insertOutbox.Parameters.AddWithValue("id", Guid.NewGuid());
        insertOutbox.Parameters.AddWithValue("p", payload);
        await insertOutbox.ExecuteNonQueryAsync();
    }

    await tx.CommitAsync();

    return Results.Created($"/orders/{orderId}",
        new OrderDto(orderId, userId, request.Amount, request.Description ?? "", "NEW"));
});

// 2) Список заказов пользователя
app.MapGet("/orders", async ([FromHeader(Name = UserHeader)] string? userId, NpgsqlDataSource ds) =>
{
    if (string.IsNullOrWhiteSpace(userId))
        return Results.BadRequest(new { error = $"Нужен заголовок {UserHeader}" });

    await using var cmd = ds.CreateCommand(
        "SELECT id, user_id, amount, description, status FROM orders WHERE user_id = @u ORDER BY created_at DESC");
    cmd.Parameters.AddWithValue("u", userId);

    var result = new List<OrderDto>();
    await using var reader = await cmd.ExecuteReaderAsync();
    while (await reader.ReadAsync())
        result.Add(new OrderDto(reader.GetGuid(0), reader.GetString(1), reader.GetDecimal(2),
            reader.GetString(3), reader.GetString(4)));

    return Results.Ok(result);
});

// 3) Статус отдельного заказа
app.MapGet("/orders/{id:guid}", async (
    Guid id,
    [FromHeader(Name = UserHeader)] string? userId,
    NpgsqlDataSource ds) =>
{
    if (string.IsNullOrWhiteSpace(userId))
        return Results.BadRequest(new { error = $"Нужен заголовок {UserHeader}" });

    await using var cmd = ds.CreateCommand(
        "SELECT id, user_id, amount, description, status FROM orders WHERE id = @id AND user_id = @u");
    cmd.Parameters.AddWithValue("id", id);
    cmd.Parameters.AddWithValue("u", userId);

    await using var reader = await cmd.ExecuteReaderAsync();
    if (!await reader.ReadAsync()) return Results.NotFound();

    return Results.Ok(new OrderDto(reader.GetGuid(0), reader.GetString(1), reader.GetDecimal(2),
        reader.GetString(3), reader.GetString(4)));
});

app.Run();
