# ВышМаркет — асинхронное межсервисное взаимодействие (КПО, ДЗ-4)

Два микросервиса на **C# / .NET 8** (Orders Service и Payments Service), API Gateway на YARP,
брокер **RabbitMQ**, отдельная **PostgreSQL** у каждого сервиса. Всё поднимается одной командой:

```bash
docker compose up --build
```

| Что | Адрес |
|---|---|
| API Gateway (единая точка входа) | http://localhost:8080/api/... |
| Swagger Orders Service | http://localhost:5001/swagger |
| Swagger Payments Service | http://localhost:5002/swagger |
| RabbitMQ UI | http://localhost:15672 (guest / guest) |

Postman-коллекция: `postman/VyshMarket.postman_collection.json` (переменные `baseUrl`, `userId`, `orderId`).

## Архитектура

```
                      +--> Payments Service --- payments-db
 Клиент --> API Gateway                 ^   |
                      +--> Orders Service      |   | (RabbitMQ)
                              |   ^           v   |
                          orders-db  +--- очереди: payments.tasks  ->  Payments
                                                  orders.payment-results  ->  Orders
```

- **API Gateway** — только маршрутизация: `/api/orders/**` → Orders, `/api/accounts/**` → Payments (префикс `/api` срезается).
- **Orders Service** — создание заказа, список заказов, статус заказа.
- **Payments Service** — создание счёта, пополнение, баланс; обработка оплат заказов.
- `user_id` приходит в заголовке `X-User-Id` (как «из инфраструктуры компании»). Один пользователь — не более одного счёта.
- Остатки на складе не моделируются.

## Сценарий создания заказа

1. `POST /api/orders` → Orders Service **в одной транзакции** создаёт заказ (`NEW`) и запись в `outbox` (задача на оплату). Клиент сразу получает `201` и id заказа.
2. Фоновый `OutboxDispatcher` читает неотправленные записи `outbox` и публикует в очередь `payments.tasks`
   (publisher confirms; после подтверждения брокера запись помечается отправленной).
3. Payments Service (`InboxConsumer`) кладёт задачу в таблицу `inbox` и только потом делает `ack`.
4. `InboxProcessor` берёт необработанные задачи из `inbox` и **в одной транзакции**: списывает деньги
   (или фиксирует отказ: нет счёта / не хватает денег), записывает итог в `payments`, кладёт событие в свой `outbox`,
   помечает задачу в `inbox` обработанной.
5. `OutboxDispatcher` Payments Service публикует событие в очередь `orders.payment-results`.
6. Orders Service (`PaymentResultConsumer`) получает результат и переводит заказ `NEW → FINISHED` (успех)
   или `NEW → CANCELLED` (отказ).

Статусы заказа: `NEW` — сразу после создания, `FINISHED` — оплата прошла, `CANCELLED` — оплата не удалась.

## Как обеспечена отказоустойчивость

**At-least-once доставка.** Сообщение не теряется ни на одном шаге:
очереди и сообщения durable/persistent, данные RabbitMQ лежат в volume (`rabbitmq-data`, узел с фиксированным `hostname`),
поэтому сообщения переживают и рестарт, и `docker compose down`/`up`; публикация идёт только из `outbox` с подтверждением брокера, потребители используют ручной `ack`
(при ошибке — `nack` с возвратом в очередь). Если сервис упал между записью в БД и отправкой — запись остаётся в `outbox` и уйдёт после рестарта.
Дубли возможны, поэтому обработка идемпотентна.

**«Ядовитые» сообщения и DLQ.** У каждой очереди есть очередь `<имя>.dlq`. Сообщение, которое никогда не удастся обработать
(не разбирается JSON, нет `message_id`, нет `OrderId`/`UserId`, некорректная сумма), не возвращается в очередь по кругу,
а отклоняется (`reject` без requeue) и попадает в DLQ, где его можно разобрать вручную. Задача на оплату проверяется
**до** записи в `inbox`, поэтому битая задача не может заблокировать обработку остальных. Временные ошибки (БД недоступна и т. п.)
по-прежнему приводят к `nack` с возвратом в очередь.

**Ключ идемпотентности.** Сервисы публикуют `message_id` в виде GUID. Если `message_id` — произвольная строка
(например, отправлена вручную из RabbitMQ UI), она детерминированно переводится в GUID, так что дубли с одинаковым `message_id` всё равно отсекаются.

**Transactional Outbox (Orders и Payments).** Изменение бизнес-данных и запись о событии коммитятся атомарно,
поэтому «заказ создан, но задача на оплату потерялась» и обратное невозможны. Несколько экземпляров диспетчера не конфликтуют:
выборка `FOR UPDATE SKIP LOCKED`.

**Transactional Inbox (Payments).** Задача сначала сохраняется в БД (`inbox.message_id` — PK, повторная доставка
игнорируется `ON CONFLICT DO NOTHING`), а уже потом обрабатывается. Так «ack» не означает «потеряли необработанное».

**Effectively exactly once для списания.** Три уровня защиты:
1. `inbox.message_id` (PK) — одно и то же сообщение не попадёт в обработку дважды;
2. `payments.order_id` (PK) — на заказ есть одна запись об оплате; даже если придёт *другое* сообщение про тот же заказ,
   `INSERT ... ON CONFLICT DO NOTHING` вернёт 0 строк и списания не будет (при конкурентной вставке вторая транзакция дожидается первой);
3. списание, запись итога, событие в `outbox` и отметка в `inbox` — **одна транзакция**: либо всё, либо ничего.

Повторный результат оплаты на стороне Orders тоже безопасен: статус меняется только `WHERE status = 'NEW'`.

**Параллельные операции по балансу.** Никакого «прочитал баланс → посчитал → записал». Только атомарные инструкции:

```sql
-- пополнение
UPDATE accounts SET balance = balance + @a WHERE user_id = @u RETURNING balance;
-- списание (Compare-and-Swap по условию)
UPDATE accounts SET balance = balance - @a WHERE user_id = @u AND balance >= @a;
```

Плюс `CHECK (balance >= 0)` в схеме как последний рубеж. Суммы заказа и пополнения ограничены сверху (1 000 000 000),
а пополнение, которое переполнило бы баланс, возвращает `409`, а не `500`. Одновременные пополнения и списания не теряются и баланс не уходит в минус.

## API

Во всех запросах нужен заголовок `X-User-Id`.

| Метод | Путь (через gateway) | Описание |
|---|---|---|
| POST | `/api/accounts` | Создать счёт (`201`; `409`, если уже есть) |
| POST | `/api/accounts/topup` | Пополнить счёт, тело `{"amount": 500}` (`404`, если счёта нет) |
| GET | `/api/accounts/balance` | Баланс |
| POST | `/api/orders` | Создать заказ, тело `{"amount": 300, "description": "..."}` — запускает оплату асинхронно |
| GET | `/api/orders` | Список заказов пользователя |
| GET | `/api/orders/{id}` | Статус заказа |

Пример:

```bash
curl -X POST localhost:8080/api/accounts       -H "X-User-Id: user-1"
curl -X POST localhost:8080/api/accounts/topup -H "X-User-Id: user-1" -H "Content-Type: application/json" -d '{"amount":1000}'
curl -X POST localhost:8080/api/orders         -H "X-User-Id: user-1" -H "Content-Type: application/json" -d '{"amount":300,"description":"Кружка"}'
curl          localhost:8080/api/orders/<id>   -H "X-User-Id: user-1"     # NEW -> FINISHED через ~1 сек
curl          localhost:8080/api/accounts/balance -H "X-User-Id: user-1" # 700
```

## Как проверить сценарии

- **Успех:** счёт → пополнение → заказ на сумму ≤ баланса → `FINISHED`, баланс уменьшился.
- **Нет денег / нет счёта:** заказ на сумму > баланса (или пользователь без счёта) → `CANCELLED`, баланс не изменился.
- **Дубликат сообщения:** в RabbitMQ UI (очередь `payments.tasks` → Publish message) отправьте два раза сообщение
  с одинаковым свойством `message_id` (любая строка, например `dup-1`) и телом `{"OrderId":"<id заказа>","UserId":"user-1","Amount":300}`; в логах `payments-service`
  будет «дубль проигнорирован», баланс спишется один раз.
- **Битое сообщение:** опубликуйте в `payments.tasks` сообщение с телом `{}` — оно окажется в `payments.tasks.dlq`,
  а обычные заказы продолжат оплачиваться.
- **Отказоустойчивость:** `docker compose stop payments-service`, создайте заказ (он `NEW`, задача ждёт в очереди/outbox),
  `docker compose start payments-service` — заказ дойдёт до `FINISHED`/`CANCELLED`.

## Структура репозитория

```
src/Common            общие контракты сообщений, RabbitMQ-обвязка, OutboxDispatcher
src/OrdersService     заказы (минимальный ASP.NET Core API + фоновые сервисы)
src/PaymentsService   счета и оплаты (API + InboxConsumer + InboxProcessor)
src/ApiGateway        YARP, только routing
postman/              коллекция Postman
docker-compose.yml    rabbitmq, 2 × postgres, 3 сервиса (у rabbitmq и баз — volumes)
```

## Допущения

- Таблицы создаются самим сервисом при старте (`CREATE TABLE IF NOT EXISTS`), миграции не используются ради простоты.
- Сумма — `decimal`, от 0.01 до 1 000 000 000, не более 2 знаков после запятой; валюта одна.
- Сообщения из DLQ автоматически не переотправляются: их разбирают вручную.
