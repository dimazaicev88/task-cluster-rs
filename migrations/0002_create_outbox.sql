CREATE TABLE IF NOT EXISTS outbox (
    id               UUID PRIMARY KEY,
    task_id          UUID NOT NULL REFERENCES tasks(id),
    subject          TEXT NOT NULL,
    payload          BYTEA NOT NULL,
    headers          JSONB NOT NULL,
    publish_attempts INTEGER NOT NULL DEFAULT 0,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at     TIMESTAMPTZ,
    last_error       TEXT
);

COMMENT ON TABLE outbox IS 'Transactional Outbox: сообщения, ожидающие надёжной публикации в NATS после фиксации задачи в PostgreSQL.';
COMMENT ON COLUMN outbox.id IS 'Уникальный идентификатор записи outbox.';
COMMENT ON COLUMN outbox.task_id IS 'Идентификатор задачи, к которой относится публикуемое сообщение.';
COMMENT ON COLUMN outbox.subject IS 'NATS subject, в который необходимо опубликовать сообщение.';
COMMENT ON COLUMN outbox.payload IS 'Сериализованный конверт задачи в байтовом виде для публикации в NATS.';
COMMENT ON COLUMN outbox.headers IS 'NATS headers сообщения в формате JSON, включая Content-Type, Nats-Msg-Id и версию схемы.';
COMMENT ON COLUMN outbox.publish_attempts IS 'Количество попыток публикации сообщения в NATS.';
COMMENT ON COLUMN outbox.created_at IS 'Время создания записи outbox в транзакции создания задачи.';
COMMENT ON COLUMN outbox.published_at IS 'Время получения PubAck от JetStream; NULL означает, что публикация ещё не подтверждена.';
COMMENT ON COLUMN outbox.last_error IS 'Описание последней ошибки публикации; используется для диагностики и повторных попыток.';

CREATE INDEX IF NOT EXISTS outbox_unpublished_idx ON outbox (created_at)
WHERE published_at IS NULL;
