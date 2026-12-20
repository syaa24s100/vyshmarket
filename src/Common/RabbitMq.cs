using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Security.Cryptography;
using System.Text;

namespace VyshMarket.Common;

public static class RabbitMqExtensions
{
    public static IServiceCollection AddRabbitMq(this IServiceCollection services, IConfiguration config)
    {
        services.AddSingleton(new RabbitMqConnectionProvider(
            config["RabbitMq:Host"] ?? "localhost",
            int.Parse(config["RabbitMq:Port"] ?? "5672"),
            config["RabbitMq:User"] ?? "guest",
            config["RabbitMq:Password"] ?? "guest"));
        services.AddSingleton<RabbitPublisher>();
        return services;
    }
}

public static class QueueTopology
{
    /// <summary>
    /// Объявляет durable-очередь и её DLQ (&lt;queue&gt;.dlq). Сообщения, отклонённые без возврата
    /// (нечитаемые, без message_id), уходят в DLQ — их можно посмотреть в RabbitMQ UI.
    /// Публикатор и потребитель объявляют очередь одинаково, иначе RabbitMQ вернёт PRECONDITION_FAILED.
    /// </summary>
    public static void Declare(IModel channel, string queue)
    {
        var dlq = queue + ".dlq";
        channel.QueueDeclare(dlq, durable: true, exclusive: false, autoDelete: false);
        channel.QueueDeclare(queue, durable: true, exclusive: false, autoDelete: false,
            arguments: new Dictionary<string, object>
            {
                ["x-dead-letter-exchange"] = "",
                ["x-dead-letter-routing-key"] = dlq
            });
    }
}

/// <summary>Одно разделяемое соединение с RabbitMQ, с повторными попытками при старте.</summary>
public sealed class RabbitMqConnectionProvider : IDisposable
{
    private readonly ConnectionFactory _factory;
    private readonly object _gate = new();
    private IConnection? _connection;

    public RabbitMqConnectionProvider(string host, int port, string user, string password)
    {
        _factory = new ConnectionFactory
        {
            HostName = host,
            Port = port,
            UserName = user,
            Password = password,
            DispatchConsumersAsync = true,
            AutomaticRecoveryEnabled = true,
            NetworkRecoveryInterval = TimeSpan.FromSeconds(3)
        };
    }

    public IConnection GetConnection()
    {
        lock (_gate)
        {
            if (_connection is { IsOpen: true }) return _connection;

            for (var attempt = 1; ; attempt++)
            {
                try
                {
                    _connection?.Dispose();
                    _connection = _factory.CreateConnection();
                    return _connection;
                }
                catch (Exception) when (attempt < 30)
                {
                    Thread.Sleep(2000);
                }
            }
        }
    }

    public void Dispose() => _connection?.Dispose();
}

/// <summary>Публикация с publisher confirms: сообщение считается отправленным только после подтверждения брокера.</summary>
public sealed class RabbitPublisher(RabbitMqConnectionProvider provider) : IDisposable
{
    private readonly object _gate = new();
    private IModel? _channel;

    public void Publish(string queue, Guid messageId, byte[] body)
    {
        lock (_gate)
        {
            if (_channel is not { IsOpen: true })
            {
                _channel?.Dispose();
                _channel = provider.GetConnection().CreateModel();
                _channel.ConfirmSelect();
            }

            QueueTopology.Declare(_channel, queue);

            var props = _channel.CreateBasicProperties();
            props.Persistent = true;
            props.MessageId = messageId.ToString();
            props.ContentType = "application/json";

            _channel.BasicPublish(exchange: "", routingKey: queue, basicProperties: props, body: body);
            _channel.WaitForConfirmsOrDie(TimeSpan.FromSeconds(5));
        }
    }

    public void Dispose() => _channel?.Dispose();
}

/// <summary>
/// Базовый потребитель очереди с ручным ack. Если HandleAsync бросил исключение — nack с возвратом в очередь
/// (at-least-once). Идемпотентность обработки — ответственность наследника.
/// </summary>
public abstract class QueueConsumer(RabbitMqConnectionProvider provider, ILogger logger) : BackgroundService
{
    protected abstract string Queue { get; }

    protected abstract Task HandleAsync(Guid messageId, byte[] body, CancellationToken ct);

    /// <summary>
    /// message_id — ключ идемпотентности. Наши сервисы шлют GUID; произвольную строку (например, из RabbitMQ UI)
    /// детерминированно превращаем в GUID, чтобы дубли с одинаковым message_id по-прежнему отсекались.
    /// Без message_id идемпотентность не обеспечить — такое сообщение отклоняется.
    /// </summary>
    private static Guid ParseMessageId(string? messageId)
    {
        if (string.IsNullOrWhiteSpace(messageId))
            throw new PoisonMessageException("нет свойства message_id");
        if (Guid.TryParse(messageId, out var id))
            return id;
        return new Guid(MD5.HashData(Encoding.UTF8.GetBytes(messageId)));
    }

    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            try
            {
                var connection = await Task.Run(() => provider.GetConnection(), ct);
                using var channel = connection.CreateModel();
                QueueTopology.Declare(channel, Queue);
                channel.BasicQos(0, 10, false);

                var closed = new TaskCompletionSource();
                channel.ModelShutdown += (_, _) => closed.TrySetResult();

                var consumer = new AsyncEventingBasicConsumer(channel);
                consumer.Received += async (_, ea) =>
                {
                    try
                    {
                        var id = ParseMessageId(ea.BasicProperties.MessageId);
                        await HandleAsync(id, ea.Body.ToArray(), ct);
                        channel.BasicAck(ea.DeliveryTag, false);
                    }
                    catch (Exception ex) when (ex is PoisonMessageException or System.Text.Json.JsonException)
                    {
                        // Повтор не поможет: вместо бесконечного цикла nack/redeliver — в DLQ.
                        logger.LogError("Сообщение из {Queue} отклонено и отправлено в {Queue}.dlq: {Reason}", Queue, Queue, ex.Message);
                        try { channel.BasicReject(ea.DeliveryTag, false); } catch { /* канал закрыт */ }
                    }
                    catch (Exception ex)
                    {
                        logger.LogError(ex, "Не удалось обработать сообщение из {Queue}, вернём в очередь", Queue);
                        try { channel.BasicNack(ea.DeliveryTag, false, true); } catch { /* канал закрыт */ }
                    }
                };
                channel.BasicConsume(Queue, autoAck: false, consumer);
                logger.LogInformation("Слушаем очередь {Queue}", Queue);

                await Task.WhenAny(closed.Task, Task.Delay(Timeout.Infinite, ct));
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                logger.LogWarning(ex, "Потребитель {Queue} потерял соединение, переподключаемся", Queue);
                await Task.Delay(3000, CancellationToken.None);
            }
        }
    }
}
