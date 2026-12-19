CREATE TABLE IF NOT EXISTS tasks (
    id               UUID PRIMARY KEY,
    idempotency_key  TEXT UNIQUE,
    queue            TEXT NOT NULL,
    kind             TEXT NOT NULL,
    schema_version   INTEGER NOT NULL,
    payload          JSONB NOT NULL,
    status           TEXT NOT NULL,
    attempts         INTEGER NOT NULL DEFAULT 0,
    worker_id        TEXT,
    result           JSONB,
    last_error       TEXT,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    started_at       TIMESTAMPTZ,
    finished_at      TIMESTAMPTZ,
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

COMMENT ON TABLE tasks IS 'Задачи системы: входные данные, текущее состояние, попытки выполнения и результат.';
COMMENT ON COLUMN tasks.id IS 'Уникальный идентификатор задачи (UUIDv7), формируется сервером.';
COMMENT ON COLUMN tasks.idempotency_key IS 'Необязательный клиентский ключ идемпотентности; предотвращает повторное создание задачи.';
COMMENT ON COLUMN tasks.queue IS 'Имя очереди; определяет NATS subject и набор воркеров, которые могут получить задачу.';
COMMENT ON COLUMN tasks.kind IS 'Тип задачи; определяет обработчик и JSON Schema для проверки payload.';
COMMENT ON COLUMN tasks.schema_version IS 'Версия контракта конверта задачи для совместимости производителей и воркеров.';
COMMENT ON COLUMN tasks.payload IS 'Входные параметры задачи в формате JSON.';
COMMENT ON COLUMN tasks.status IS 'Текущий статус в машине состояний: pending, running, retry, succeeded, failed или archived.';
COMMENT ON COLUMN tasks.attempts IS 'Количество попыток выполнения задачи.';
COMMENT ON COLUMN tasks.worker_id IS 'Идентификатор воркера, выполняющего задачу или выполнявшего последнюю попытку.';
COMMENT ON COLUMN tasks.result IS 'Результат успешного выполнения задачи в формате JSON; NULL до завершения.';
COMMENT ON COLUMN tasks.last_error IS 'Описание последней ошибки выполнения задачи.';
COMMENT ON COLUMN tasks.created_at IS 'Время создания задачи сервером.';
COMMENT ON COLUMN tasks.started_at IS 'Время начала выполнения задачи; NULL, если выполнение ещё не начиналось.';
COMMENT ON COLUMN tasks.finished_at IS 'Время перехода задачи в терминальный статус; NULL для незавершённой задачи.';
COMMENT ON COLUMN tasks.updated_at IS 'Время последнего изменения состояния задачи.';

CREATE INDEX IF NOT EXISTS tasks_queue_status_idx ON tasks (queue, status);
