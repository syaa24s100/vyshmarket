namespace VyshMarket.PaymentsService;

public static class Schema
{
    public const string Sql = """
        CREATE TABLE IF NOT EXISTS accounts (
            user_id text PRIMARY KEY,
            balance numeric(18, 2) NOT NULL DEFAULT 0 CHECK (balance >= 0)
        );

        -- Transactional Inbox: принятые из очереди задачи. PK по message_id отсекает дубли доставки.
        CREATE TABLE IF NOT EXISTS inbox (
            message_id   uuid PRIMARY KEY,
            order_id     uuid        NOT NULL,
            payload      text        NOT NULL,
            received_at  timestamptz NOT NULL DEFAULT now(),
            processed_at timestamptz NULL
        );
        CREATE INDEX IF NOT EXISTS ix_inbox_pending ON inbox (received_at) WHERE processed_at IS NULL;

        -- Итог оплаты по заказу. PK по order_id — главная гарантия "не больше одного списания за заказ".
        CREATE TABLE IF NOT EXISTS payments (
            order_id   uuid PRIMARY KEY,
            user_id    text           NOT NULL,
            amount     numeric(18, 2) NOT NULL,
            success    boolean        NOT NULL,
            reason     text           NULL,
            created_at timestamptz    NOT NULL DEFAULT now()
        );

        -- Transactional Outbox: события о результате оплаты.
        CREATE TABLE IF NOT EXISTS outbox (
            id         uuid PRIMARY KEY,
            payload    text        NOT NULL,
            created_at timestamptz NOT NULL DEFAULT now(),
            sent_at    timestamptz NULL
        );
        CREATE INDEX IF NOT EXISTS ix_outbox_pending ON outbox (created_at) WHERE sent_at IS NULL;
        """;
}
