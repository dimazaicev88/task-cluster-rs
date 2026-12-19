CREATE TABLE IF NOT EXISTS task_events (
    event_id    UUID PRIMARY KEY,
    task_id     UUID NOT NULL,
    event_type  TEXT NOT NULL,
    worker_id   TEXT,
    attempt     INTEGER,
    payload     JSONB NOT NULL,
    occurred_at TIMESTAMPTZ NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

COMMENT ON TABLE task_events IS 'Журнал событий выполнения задач; обеспечивает аудит и идемпотентную обработку событий по event_id.';
COMMENT ON COLUMN task_events.event_id IS 'Уникальный идентификатор события; предотвращает повторную обработку одного события.';
COMMENT ON COLUMN task_events.task_id IS 'Идентификатор задачи, к которой относится событие.';
COMMENT ON COLUMN task_events.event_type IS 'Тип события контракта, например task.started, task.retrying, task.succeeded или task.failed.';
COMMENT ON COLUMN task_events.worker_id IS 'Идентификатор воркера, сформировавшего событие.';
COMMENT ON COLUMN task_events.attempt IS 'Номер попытки выполнения, к которой относится событие.';
COMMENT ON COLUMN task_events.payload IS 'Данные события в формате JSON: результат, ошибка или сведения о ходе выполнения.';
COMMENT ON COLUMN task_events.occurred_at IS 'Время возникновения события по данным воркера.';
COMMENT ON COLUMN task_events.created_at IS 'Время сохранения события в PostgreSQL.';

CREATE INDEX IF NOT EXISTS task_events_task_occurred_idx ON task_events (task_id, occurred_at);
