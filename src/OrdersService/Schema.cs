namespace VyshMarket.OrdersService;

public static class Schema
{
    public const string Sql = """
        CREATE TABLE IF NOT EXISTS orders (
            id          uuid PRIMARY KEY,
            user_id     text           NOT NULL,
            amount      numeric(18, 2) NOT NULL CHECK (amount > 0),
            description text           NOT NULL DEFAULT '',
            status      text           NOT NULL CHECK (status IN ('NEW', 'FINISHED', 'CANCELLED')),
            created_at  timestamptz    NOT NULL DEFAULT now()
        );
        CREATE INDEX IF NOT EXISTS ix_orders_user ON orders (user_id, created_at DESC);

        CREATE TABLE IF NOT EXISTS outbox (
            id         uuid PRIMARY KEY,
            payload    text        NOT NULL,
            created_at timestamptz NOT NULL DEFAULT now(),
            sent_at    timestamptz NULL
        );
        CREATE INDEX IF NOT EXISTS ix_outbox_pending ON outbox (created_at) WHERE sent_at IS NULL;
        """;
}
