# План-задание для Kimi Code

## 1. Цель

Реализовать распределённый сервер задач со следующими характеристиками:

- сервер принимает задачи через публичный HTTP API и gRPC API для SDK;
- NATS JetStream используется для надёжной доставки;
- поддерживается до 2000 воркеров в отдельных LXC-контейнерах;
- каждый воркер имеет настраиваемую конкурентность;
- обработчики могут блокировать поток;
- долгие задачи продлевают аренду через `Progress`;
- реализуется best-effort отмена активных задач, аналогичная Asynq;
- воркеры можно создавать в отдельных Rust- и Go-проектах;
- статусы и результаты задач доступны через API;
- система переживает перезапуск воркеров, сервера и отдельных NATS-нод;
- повторная доставка не должна приводить к некорректному дублированию результатов.

Основной принцип:

> JetStream отвечает за доставку, PostgreSQL — за состояние и результаты, Core NATS — за heartbeat и best-effort отмену.

---

## 2. Принятые архитектурные решения

Не выносить эти решения на дополнительное согласование, использовать их как исходные требования:

| Компонент | Решение |
|---|---|
| REST-сервер | Rust, Axum |
| gRPC-сервер | Rust, `tonic` |
| Control plane SDK | gRPC с Protobuf; Rust `tonic`, Go `google.golang.org/grpc` |
| Centrifugo client | Официальный `centrifugal/centrifuge-rust` (`centrifuge-client`) |
| Rust-клиент NATS | `async-nats` |
| Go-клиент NATS | официальный `nats.go` |
| Формат сообщений | JSON для NATS, Protobuf для gRPC |
| Описание контрактов | JSON Schema, OpenAPI и Protobuf |
| Идентификатор задачи | UUIDv7 в строковом представлении |
| Состояние задач | PostgreSQL |
| Надёжная публикация из БД | Transactional Outbox |
| Конкурентность Rust | `Semaphore` + `spawn_blocking` |
| Конкурентность Go | semaphore на основе buffered channel |
| Отмена Rust | `CancellationToken` |
| Отмена Go | `context.Context` |
| Heartbeat | Core NATS, каждые 5 секунд |
| Worker timeout | 15 секунд |
| Подтверждения | Explicit Ack |
| `AckWait` | 60 секунд |
| `Progress` | Каждые 20 секунд |
| Максимум попыток | 5 доставок, включая первоначальную |
| Отмена | Best-effort, только активные задачи |
| Поведение после отмены | Как failed attempt, с retry по общей политике |

---

## 3. Общая архитектура

```text
                         ┌────────────────────┐
                         │     PostgreSQL     │
                         │                    │
                         │ tasks              │
                         │ outbox             │
                         │ task_events        │
                         └─────────▲──────────┘
                                   │
Клиент                             │
   │                               │
   │ HTTP                          │
   ▼                               │
┌──────────────────────────────────────────────┐
│                   Server                     │
│                                              │
│ HTTP API + gRPC API для SDK                  │
│ Outbox Publisher ───────────┐                │
│ Event Projector             │                │
│ Heartbeat Monitor           │                │
│ DLQ Manager                 │                │
└──────────────▲──────────────┼────────────────┘
               │              │
               │              │ Publish + PubAck
               │              ▼
               │      ┌─────────────────────────┐
               │      │     NATS JetStream      │
               │      │                         │
               │      │ Stream JOBS             │
               │      │ Stream TASK_EVENTS      │
               │      │ Stream JOBS_DLQ         │
               │      └───────────┬─────────────┘
               │                  │
               │                  │ Pull
               │                  ▼
               │      ┌─────────────────────────┐
               │      │ Workers                 │
               │      │                         │
               │      │ Rust LXC × N            │
               │      │ Go LXC × M              │
               │      │ N + M ≤ 2000            │
               │      └───────────┬─────────────┘
               │                  │
               └──────────────────┘
                    Task events

Core NATS:
Workers ──heartbeat──> Server
Server  ──cancel─────> Все workers
```

Сервер не выбирает конкретный воркер и не поддерживает с ним постоянное HTTP-соединение. Синхронные вызовы SDK и подписка на события задачи используют gRPC; доставка задач и надёжных событий остаётся в NATS.

### 3.1. Выводы из `console-server` и `tqs`

Анализ `console-server` и используемого им сервиса `tqs` подтвердил две модели использования воркеров:

- внутренний Go-воркер на Asynq/Redis выполняет оркестрацию LXC, K8s и БД: один процесс обслуживает одну очередь, масштабирование выполняется добавлением реплик на ту же очередь;
- внешние TQS-воркеры выполняют команды на конкретных машинах: `console-server` обращается к ним через HTTP, передаёт bash-команды, скрипты и файлы, затем опрашивает статус по `queue + task_id` или ожидает несколько задач группы.

Реализация `tqs` добавляет важные детали: воркер одновременно слушает основную очередь и `<queue>-environment` с независимой concurrency; версия, concurrency и hash бинарника кодируются в имени служебной очереди; stdout/stderr передаются в Centrifugo по мере выполнения; self-update скачивает бинарник из QAR и перезапускает systemd-сервис. Типы задач — `cli-command`, `execute-script`, `file-upload`, `self-update`, retention результата — 8 часов.

Имена внутренних очередей кодируют тип операции, группу проектов и контур: `db-<group>`, `k8s-<group>`, `slim-<group>`, `pull-<group>`, `command-<group>`, `autotest-<group>`, `scheduler`; вне production добавляется `-<env>`. Для команд на конкретной LXC очередь совпадает с hostname. Обычные очереди работают с `Concurrency = 1`, автотестовые — с `Concurrency = 5`.

Для текущего проекта принимаются следующие правила:

- SDK поддерживает несколько очередей, но эксплуатационный профиль по умолчанию — одна очередь на процесс воркера; масштабирование — дополнительные реплики;
- имена очередей формируются централизованно из типа нагрузки, группы и контура либо hostname; ручное размножение строк конфигурации не допускается;
- операции с общим состоянием и нарушающие идемпотентность side effects выполняются с `concurrency = 1`; повышать конкурентность можно только после подтверждения безопасности конкретного `kind`;
- длительные команды используют `Progress`, а не фиксированный retention на 720 часов; таймаут выполнения и таймаут ожидания клиентом разделяются;
- текущая политика `max_deliver = 5`, retry и DLQ сохраняется; поведение `MaxRetry(0)` из `console-server` не переносится, а ручной recovery выполняется через повторную постановку из DLQ;
- shutdown обязан прекратить получение новых задач и дождаться активных в пределах `WORKER_SHUTDOWN_TIMEOUT`; обрыв долгих задач сразу по `SIGTERM` не считается корректным завершением;
- scheduler выделяется в отдельную роль с одним активным экземпляром на расписание и контур, чтобы реплики воркеров не порождали дубликаты cron-задач;
- основная и вспомогательная `<queue>-environment` очереди имеют независимые consumer и concurrency, поэтому длительная команда не блокирует доставку environment;
- версия и checksum бинарника передаются в heartbeat, а служебные очереди с метаданными в имени не создаются;
- live-логи имеют отдельный поток с ограниченной буферизацией; сохранение финального результата не зависит от доступности Centrifugo;
- rollout хранит целевую версию до её подтверждения и повторяет best-effort команду при появлении устаревшего воркера online, включая возврат после offline;
- `tqs` и `console-server` встраивают Rust или Go SDK и создают собственных воркеров с собственными обработчиками; producer client, worker и inspector следуют модели Asynq;
- legacy HTTP-адаптер нужен только для существующих вызовов без миграции на SDK; групповые команды и доменные связи `app_uid ↔ task_id` остаются в коде приложений и не усложняют универсальное ядро.

Источники `console-server`: `cmd/worker/worker.go`, `internal/worker/common_worker.go`, `internal/worker/tasks/add_tasks.go`, `internal/settings/server_config.go`, `internal/lib/tqs/tqs.go`, `internal/worker/steps/handler_command_group.go`, `artifacts/install_tqs_worker*.sh`. Источники `tqs`: `internal/routes/routes.go`, `internal/workers/common_worker.go`, `internal/workers/handlers/`, `internal/handlers/`, `internal/qar/qar_service.go`, `internal/writers/`.

---

## 4. Структура репозитория

Создать monorepo:

```text
task-platform/
├── Cargo.toml
├── go.work
├── README.md
│
├── crates/
│   ├── contracts/
│   │   ├── Cargo.toml
│   │   ├── openapi.yaml
│   │   ├── task-envelope-v1.schema.json
│   │   ├── task-event-v1.schema.json
│   │   ├── task-result-v1.schema.json
│   │   ├── cancel-request-v1.schema.json
│   │   ├── worker-heartbeat-v1.schema.json
│   │   ├── worker-update-v1.schema.json
│   │   ├── examples/
│   │   │   ├── task.json
│   │   │   ├── event.json
│   │   │   ├── task-result.json
│   │   │   ├── cancel-request.json
│   │   │   ├── worker-update.json
│   │   │   ├── enqueue-request.pb
│   │   │   └── heartbeat.json
│   │   ├── tasks/
│   │   │   ├── example-echo-v1.schema.json
│   │   │   └── example-blocking-v1.schema.json
│   │   ├── proto/taskcluster/v1/
│   │   │   ├── task_service.proto
│   │   │   └── worker_service.proto
│   │   ├── src/
│   │   │   ├── lib.rs
│   │   │   └── protocol.rs
│   │   └── tests/
│   │       └── contracts.rs
│   │
│   ├── server/
│   │   ├── Cargo.toml
│   │   └── src/
│   │       ├── main.rs
│   │       ├── config.rs
│   │       ├── api/
│   │       │   ├── mod.rs
│   │       │   ├── tasks.rs
│   │       │   └── workers.rs
│   │       ├── grpc/
│   │       │   ├── mod.rs
│   │       │   ├── tasks.rs
│   │       │   └── workers.rs
│   │       ├── db/
│   │       │   ├── mod.rs
│   │       │   ├── tasks.rs
│   │       │   ├── outbox.rs
│   │       │   └── events.rs
│   │       ├── nats/
│   │       │   ├── mod.rs
│   │       │   ├── provision.rs
│   │       │   ├── publisher.rs
│   │       │   └── cancellation.rs
│   │       ├── services/
│   │       │   ├── outbox_publisher.rs
│   │       │   ├── event_projector.rs
│   │       │   ├── heartbeat_monitor.rs
│   │       │   └── dlq_manager.rs
│   │       ├── observability.rs
│   │       └── shutdown.rs
│   │
│   └── worker-sdk/
│       ├── Cargo.toml
│       └── src/
│           ├── lib.rs
│           ├── config.rs
│           ├── consumer.rs
│           ├── runner.rs
│           ├── handler.rs
│           ├── cancellation.rs
│           ├── heartbeat.rs
│           ├── events.rs
│           ├── errors.rs
│           └── shutdown.rs
│
├── go/
│   └── worker-sdk/
│       ├── go.mod
│       ├── config.go
│       ├── protocol.go
│       ├── worker.go
│       ├── consumer.go
│       ├── handler.go
│       ├── cancellation.go
│       ├── heartbeat.go
│       ├── events.go
│       └── errors.go
│
├── examples/
│   ├── rust-worker/
│   │   ├── Cargo.toml
│   │   └── src/main.rs
│   └── go-worker/
│       ├── go.mod
│       └── main.go
│
├── migrations/
│   ├── 0001_create_tasks.sql
│   ├── 0002_create_outbox.sql
│   ├── 0003_create_task_events.sql
│   └── 0004_add_instance_id_to_task_events.sql
│
├── deploy/
│   ├── docker-compose.yaml
│   ├── nats/
│   ├── lxc/
│   └── systemd/
│
└── tests/
    ├── integration/
    ├── interoperability/
    ├── reliability/
    └── load/
```

Должно получиться два основных типа исполняемых файлов:

- `server`;
- пользовательский worker, собранный на Rust или Go SDK.

Provision реализовать как команду сервера:

```bash
server provision
server run
```

---

## 5. Контракты

### 5.1. Задача

Subject:

```text
jobs.submit.<queue>
```

JSON:

```json
{
  "schema_version": 1,
  "id": "019c3f4e-8a42-7c20-a812-6a4d6e4e52b4",
  "queue": "default",
  "kind": "example.blocking",
  "created_at": "2026-12-19T12:00:00Z",
  "trace_id": "4f2f82c9f07b46d2a8ecbd3e5318d6df",
  "payload": {
    "duration_ms": 5000
  }
}
```

Правила:

- `queue` — один NATS subject token без точек и пробелов;
- `kind` определяет обработчик;
- `payload` валидируется относительно схемы конкретного `kind`;
- неизвестные поля envelope игнорируются для обратной совместимости;
- сервер формирует `id`, `created_at` и `trace_id`;
- воркер не изменяет исходную задачу.

NATS headers:

```text
Content-Type: application/json
Nats-Msg-Id: <task.id>
Task-Schema-Version: 1
```

### 5.2. Событие выполнения

Subject:

```text
tasks.events.<task_id>
```

Типы событий:

```text
task.started
task.progress
task.retrying
task.succeeded
task.failed
task.cancel_signal_received
```

Envelope:

```json
{
  "schema_version": 1,
  "event_id": "019c3f50-8d5d-7f31-98dc-cd4606b344c8",
  "task_id": "019c3f4e-8a42-7c20-a812-6a4d6e4e52b4",
  "event_type": "task.succeeded",
  "worker_id": "rust-worker-001",
  "instance_id": "019c3f4e-90a1-7a34-8f4d-bfefc86b6bd1",
  "attempt": 1,
  "occurred_at": "2026-12-19T12:00:05Z",
  "payload": {
    "result": {
      "status": "ok"
    }
  }
}
```

Для публикации события использовать:

```text
Nats-Msg-Id: <event_id>
```

### 5.3. Heartbeat

Subject:

```text
workers.heartbeat.<worker_id>
```

```json
{
  "schema_version": 1,
  "worker_id": "rust-worker-001",
  "instance_id": "019c3f4e-90a1-7a34-8f4d-bfefc86b6bd1",
  "language": "rust",
  "queue": "default",
  "capacity": 4,
  "in_flight": 2,
  "started_at": "2026-12-19T11:59:00Z",
  "timestamp": "2026-12-19T12:00:05Z"
}
```

### 5.4. Отмена

Subject:

```text
tasks.cancel
```

```json
{
  "schema_version": 1,
  "task_id": "019c3f4e-8a42-7c20-a812-6a4d6e4e52b4",
  "requested_at": "2026-12-19T12:00:03Z"
}
```

Команда не сохраняется в JetStream.

---

## 6. Ресурсы NATS

Реализовать `server provision`.

### Stream `JOBS`

```text
subjects:         jobs.submit.>
retention:        WorkQueue
storage:          File
discard:          New
replicas:         3 в production, 1 локально
duplicate_window: 2 минуты
max_bytes:        конфигурируемый
```

При переполнении новые задачи должны отклоняться, а старые не должны молча удаляться.

### Consumer для каждой очереди

Для очереди `default`:

```text
stream:            JOBS
durable:           WORKERS_DEFAULT
type:              Pull
filter_subject:    jobs.submit.default
ack_policy:        Explicit
ack_wait:          60 секунд
max_deliver:       5
```

Лимиты рассчитывать от общей конкурентности:

```text
total_capacity = Σ concurrency всех воркеров очереди

max_ack_pending ≥ total_capacity × 1.5
max_waiting     ≥ ожидаемое количество pull-запросов × 1.5
```

Например, при 2000 воркерах с `concurrency = 1`:

```text
max_ack_pending = 3000–5000
max_waiting     = 3000–5000
```

При `concurrency = 4` эти значения нужно пересчитать.

### Stream `TASK_EVENTS`

```text
subjects:  tasks.events.>
retention: Limits
storage:   File
replicas:  3 в production
max_age:   7 дней
```

Consumer:

```text
SERVER_EVENT_PROJECTOR
```

Несколько экземпляров сервера могут совместно использовать этот Consumer.

### Stream `JOBS_DLQ`

```text
subjects:  jobs.dlq.>
retention: Limits
storage:   File
replicas:  3 в production
max_age:   30 дней
```

---

## 7. PostgreSQL

### Таблица `tasks`

```sql
CREATE TABLE tasks (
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
```

Статусы:

```text
pending
running
retry
succeeded
failed
archived
```

Для Asynq-совместимой отмены терминальный статус `cancelled` не требуется: отмена рассматривается как failed attempt и может привести к retry.

Допустимые переходы статусов:

```text
pending   → running
running   → succeeded | retry | failed
retry     → running
succeeded → archived
failed    → archived
```

Терминальные статусы `succeeded`, `failed`, `archived` не перезаписываются запоздалыми событиями предыдущих попыток. Event Projector применяет событие только при допустимом переходе; иначе событие сохраняется в `task_events`, но статус задачи не меняется.

### Таблица `outbox`

```sql
CREATE TABLE outbox (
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
```

### Таблица `task_events`

```sql
CREATE TABLE task_events (
    event_id    UUID PRIMARY KEY,
    task_id     UUID NOT NULL,
    event_type  TEXT NOT NULL,
    worker_id   TEXT,
    instance_id UUID,
    attempt     INTEGER,
    payload     JSONB NOT NULL,
    occurred_at TIMESTAMPTZ NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

`event_id` обеспечивает идемпотентность Event Projector.

---

## 8. API

### 8.1. Публичный REST API

Реализовать и описать в OpenAPI. REST используется внешними и legacy-клиентами; SDK применяет gRPC из раздела 8.2.

Аутентификация: опциональный статический bearer-токен `SERVER_API_TOKEN`. Если переменная не задана, API работает без аутентификации — это допустимо только для локальной разработки.

### Создание задачи

```http
POST /v1/tasks
Idempotency-Key: optional-client-key
Content-Type: application/json
```

```json
{
  "queue": "default",
  "kind": "example.blocking",
  "payload": {
    "duration_ms": 5000
  }
}
```

Алгоритм:

1. Провалидировать запрос.
2. Создать UUIDv7.
3. В одной транзакции создать `tasks` и `outbox`.
4. Вернуть `202 Accepted`.

```json
{
  "task_id": "019c3f4e-8a42-7c20-a812-6a4d6e4e52b4",
  "status": "pending"
}
```

Повторный запрос с тем же `Idempotency-Key` должен вернуть существующую задачу.

### Получение задачи

```http
GET /v1/tasks/{task_id}
GET /v1/tasks?queue=&status=&kind=&cursor=&limit=
```

Возвращать статус, попытки, результат и последнюю ошибку. Список предназначен для внешних клиентов, поддерживает фильтры queue/status/kind и cursor pagination с ограниченным `limit`; `TaskInspector` вызывает эквивалентный gRPC `List`.

### Отмена активной задачи

```http
POST /v1/tasks/{task_id}/cancel
```

Алгоритм:

1. Если задача терминально завершена — `409 Conflict`.
2. Опубликовать команду в `tasks.cancel`.
3. Вернуть `202 Accepted`.

`202` означает только отправку сигнала, а не подтверждённую остановку.

Отмена pending-задачи в этой версии не реализуется.

### Восстановление задачи из DLQ

```http
POST /v1/tasks/{task_id}/requeue
Idempotency-Key: required-requeue-operation-key
```

Операция доступна для `failed`/`archived` задачи. Сервер находит исходный envelope в `JOBS_DLQ`, в одной транзакции переводит задачу в `pending`, очищает результат и ошибку, пишет audit-событие `task.requeued` и добавляет повторную публикацию в `outbox`. Повтор с тем же ключом возвращает текущее состояние без новой публикации. `Task-Attempt-Offset` сохраняет монотонность номеров попыток после перезапуска доставки.

### Воркеры

```http
GET /v1/workers
GET /v1/workers/{worker_id}
```

Состояние:

- `online`, если heartbeat был не более 15 секунд назад;
- `offline` иначе.

### Служебные endpoint

```text
GET /health/live
GET /health/ready
GET /metrics
```

Readiness должна проверять доступность PostgreSQL и NATS.

### 8.2. gRPC API для SDK

Синхронный control plane SDK использует gRPC с Protobuf вместо REST: бинарная сериализация, переиспользование соединений и server-streaming сокращают накладные расходы на enqueue, статусы и ожидание событий. REST и gRPC вызывают одни application services и имеют одинаковую семантику состояний.

Контракты находятся в `crates/contracts/proto/taskcluster/v1/`, пакет — `taskcluster.v1`:

```protobuf
service TaskService {
  rpc Enqueue(EnqueueRequest) returns (TaskAccepted);
  rpc Get(GetTaskRequest) returns (TaskStatus);
  rpc List(ListTasksRequest) returns (ListTasksResponse);
  rpc Cancel(CancelTaskRequest) returns (CancelTaskResponse);
  rpc Watch(WatchTaskRequest) returns (stream WatchResponse);
}

service WorkerService {
  rpc ListWorkers(ListWorkersRequest) returns (ListWorkersResponse);
  rpc GetWorker(GetWorkerRequest) returns (WorkerStatus);
  rpc UpdateWorkers(UpdateWorkersRequest) returns (UpdateWorkersResponse);
}
```

Правила:

- `EnqueueRequest` содержит queue/kind, `payload_json` в байтовом представлении и `idempotency_key`; JSON payload сохраняет числа без потери точности и валидируется по существующей схеме `kind`; `List` повторяет REST-фильтры и cursor pagination;
- `Watch` возвращает текущее состояние и последующие события, поддерживает `resume_after_event_id`; `TaskClient::wait` использует этот stream вместо polling;
- при reconnect stream создаётся повторно с backoff и последним подтверждённым `event_id`, поэтому события не теряются и не дублируются на клиенте;
- stream имеет bounded buffer и flow control; медленный клиент не блокирует Event Projector;
- клиенты переиспользуют gRPC-канал, задают deadline на unary RPC и keepalive на долгих streams; создание соединения на каждый вызов запрещено;
- ошибки мапятся в `INVALID_ARGUMENT`, `NOT_FOUND`, `FAILED_PRECONDITION`, `UNAVAILABLE`, `DEADLINE_EXCEEDED`; retry enqueue выполняется только с idempotency key;
- токен передаётся в metadata `authorization`, production-соединения используют TLS; размер сообщения и время stream ограничиваются конфигурацией;
- Protobuf генерирует типы для Rust и Go из одного источника; ручное расхождение полей и числовых enum не допускается.

Heartbeat, best-effort cancel и worker update продолжают использовать Core NATS. Доставка задач, подтверждения `PubAck`, retry и DLQ продолжают использовать JetStream.

### 8.3. TQS-совместимость (Этап 9)

Основной API остаётся асинхронным. Основной способ интеграции `tqs` и `console-server` — Rust или Go SDK: приложение создаёт `TaskClient`, регистрирует собственные обработчики через `Worker` и при необходимости использует `TaskInspector`. Отдельный HTTP-адаптер требуется только для legacy-вызовов, которые ещё не переведены на SDK; он преобразует legacy-поля в версионированные `kind` и payload основной системы.

| Legacy-вызов | Преобразование |
|---|---|
| `POST /api/v2/queues/{queue}/tasks/bash` | Создать задачу `shell.command`, вернуть HTTP 200 и `taskID`; очередь уже известна клиенту из path. |
| `POST /api/v2/queues/{queue}/tasks/bash-script` | Создать задачу `shell.script` с содержимым скрипта либо ссылкой на артефакт. |
| `POST /api/v2/queues/{queue}/tasks/bash/sync` | Создать задачу и ожидать результат через `GET /v1/tasks/{task_id}`; вернуть `msg`, `err`, `lastError`, `status`. |
| `POST /api/v2/queues/{queue}/tasks/upload/list` | Принять multipart `filesInfo + files`, сохранить артефакты и создать задачу доставки; после успешного завершения вернуть 204. |
| `GET /api/v2/queues/{queue}/tasks/{task_id}` | Вернуть legacy-поля `status` и `lastError` по данным основной задачи. |
| `GET .../tasks/status/{status}/all`, `GET .../tasks?status=&commandContains=` | Вернуть идентификаторы через paginated `GET /v1/tasks` с фильтрами queue/status/kind и поиском команды в безопасном индексируемом представлении. |
| `DELETE /api/v2/queues/{queue}/tasks/{task_id}` | Инициировать cancel и дождаться терминального состояния в пределах timeout; создать tombstone адаптера без удаления audit-истории ядра. |
| `POST .../tasks/workers/update`, `POST /api/v2/queues/tasks/workers/update-all` | Преобразовать версию в artifact metadata и вызвать обновление одного или всех подходящих воркеров; вернуть результат по каждому воркеру. |
| `GET /api/v2/server/{name}` | Найти online-воркер по очереди и вернуть `serverID = worker_id`; использовать heartbeat-карту вместо Asynq Inspector. |

Для списков задач обязательны cursor pagination и ограничение размера страницы; неограниченный dump PostgreSQL или NATS недопустим. Поиск по команде выполняется по отдельному безопасному полю, без сканирования секретного payload.

Execution timeout команды по умолчанию — 60 секунд. Sync-запрос использует polling раз в секунду либо legacy `pollingTime` в миллисекундах; его таймаут ожидания не отменяет задачу без явного cancel-запроса. Upload ожидает завершение до 60 секунд. Большие файлы передаются воркеру как `artifact_url + sha256`, а не как payload NATS. При `replace = false` существующий файл остаётся без изменений и считается успешно обработанным.

Payload команд включает `command` либо `script`, `cwd`, `env`, `timeout`, `centrifugo_channel` и клиентский `selfUID`. Результат содержит `stdout`, `stderr`, `exit_code`, `started_at` и `finished_at`. Секреты из env, команды с учётными данными и чувствительный stdout/stderr не записывать в логи по умолчанию. Наследование всего окружения хоста отключено: разрешённый базовый env задаётся конфигурацией воркера.

Live stdout/stderr публикуются в `tqs/task-log/<queue>` или заданный канал с `task_id`, `selfUID`, направлением потока и монотонным sequence number. Поток имеет bounded buffer и backpressure policy; недоступность Centrifugo не меняет `exit_code` и не мешает сохранить финальный результат. Размер сохраняемого вывода ограничен конфигурацией, при переполнении сохраняются начало и конец с признаком truncation.

Статусы адаптера отображаются так: `pending` → `pending`, `running` → `active`, `retry` → `retry`/`scheduled`, `succeeded` → `completed`, `failed/archived` → `archived`. Legacy retention 8 часов реализуется видимостью записей адаптера; audit-история ядра физически не удаляется. Клиентский `app_uid ↔ task_id` остаётся в доменном хранилище `console-server`; адаптер не дублирует `tqs_task`.

Heartbeat расширяется необязательным `artifact_sha256`, который вместе с `version` заменяет служебную `version=...` очередь. Legacy `concurrency` и `redisUrl` преобразуются в валидируемые изменения concurrency и `NATS_URL`; произвольные broker URL не принимаются без allowlist. После изменения concurrency heartbeat подтверждает новую capacity, а `max_ack_pending`/`max_waiting` пересчитываются от новой суммарной ёмкости очереди. Rollout хранит target version, ожидает heartbeat с новыми version/checksum и повторяет команду устаревшему воркеру после reconnect.

Для групповой команды адаптер создаёт независимые задачи на очереди hostname, ожидает их параллельно и публикует результат по каждой машине. Итог группы должен различать полный успех, частичный успех и ошибку постановки; повторная обработка родительской задачи не должна безусловно дублировать уже созданные дочерние задачи — для fan-out используется идемпотентный ключ `<parent_task_id>:<hostname>`.

Scheduler использует тот же API создания задач, имеет явную timezone и единственный активный экземпляр на набор расписаний. Репликация scheduler допускается только с leader election или эквивалентной блокировкой.

---

## 9. Фоновые компоненты сервера

### 9.1. Outbox Publisher

1. Читать неопубликованные записи.
2. При нескольких репликах использовать `FOR UPDATE SKIP LOCKED`.
3. Публиковать задачи в `jobs.submit.<queue>`.
4. Дожидаться JetStream `PubAck`.
5. Отмечать запись опубликованной.
6. При ошибке повторять с экспоненциальной задержкой и jitter.

После `PubAck`, но до обновления БД возможна повторная публикация. Это допустимо: использовать одинаковый `Nats-Msg-Id`, а обработчики должны быть идемпотентными.

### 9.2. Event Projector

1. Получать события из `TASK_EVENTS`.
2. Проверять уникальность `event_id`.
3. В транзакции обновлять `tasks` и сохранять событие.
4. После commit отправлять `Ack`.
5. При временной ошибке БД — `Nak`.
6. При невалидном событии — сохранить ошибку и `Term`.
7. Параметры Consumer `SERVER_EVENT_PROJECTOR`: `ack_wait` 30 секунд, `max_deliver` не ограничен; при повторных сбоях PostgreSQL применять backoff на стороне projector, чтобы `Nak` не блокировал обработку надолго.

### 9.3. Heartbeat Monitor

Каждый экземпляр сервера подписывается на:

```text
workers.heartbeat.*
```

Это обычная подписка, не queue group: каждый сервер получает все heartbeat и поддерживает собственную eventually-consistent карту воркеров.

Историю heartbeat не сохранять в PostgreSQL.

### 9.4. DLQ Manager

Исчерпание `max_deliver` отслеживать через JetStream advisory:

```text
$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.JOBS.<consumer>
```

Обрабатывать:

- постоянные ошибки;
- исчерпание `max_deliver`;
- невалидные задачи;
- сообщения без зарегистрированного обработчика.

Перед `Term` сообщение должно быть успешно сохранено в DLQ. При исчерпании доставок DLQ Manager дополнительно публикует `task.failed`; manual requeue выполняется через `POST /v1/tasks/{task_id}/requeue` с обязательным `Idempotency-Key`, audit-событием и transactional outbox.

---

## 10. Rust SDK

### Модель, аналогичная Asynq

Rust и Go SDK предоставляют одинаковый набор компонентов:

| Компонент | Аналог Asynq | Назначение |
|---|---|---|
| `TaskClient` | `asynq.Client` | Enqueue, idempotency options и ожидание результата через gRPC. |
| `TaskInspector` | `asynq.Inspector` | Получение, поиск и отмена задач через gRPC. |
| `Worker` + handler registry | `asynq.Server` + `ServeMux` | Получение задач из JetStream и вызов обработчиков приложения. |
| `Scheduler` | `asynq.Scheduler` | Постановка периодических задач через `TaskClient` с защитой от дублей. |

Producer и inspector подключаются только к gRPC API сервера и не требуют NATS credentials. Worker подключается к JetStream. Приложение может создавать все компоненты в одном процессе или разделять producer и consumer по процессам.

### Producer и inspector на Rust

```rust
let client = TaskClient::new(ClientConfig {
    grpc_addr: server_grpc_addr,
    api_token,
    ..Default::default()
});

let accepted = client.enqueue(TaskSubmission {
    queue: "default".into(),
    kind: "example.blocking".into(),
    payload: serde_json::json!({ "duration_ms": 5000 }),
    idempotency_key: Some("console-request-42".into()),
}).await?;

let result = client.wait(
    &accepted.task_id,
    WaitOptions {
        timeout: Duration::from_secs(60),
    },
).await?;

let inspector = TaskInspector::new(client.config().clone());
let task = inspector.get(&accepted.task_id).await?;
inspector.cancel(&accepted.task_id).await?;
```

`TaskClient::wait` использует `TaskService.Watch` и не отменяет задачу при истечении ожидания. Автоматический retry gRPC-вызова enqueue разрешён только при заданном `idempotency_key`; без него сетевой таймаут возвращается с неизвестным результатом, который клиент должен разрешить явно.

### Создание воркера на Rust

```rust
Worker::new(WorkerConfig {
    nats_url,
    stream: "JOBS".into(),
    consumer: "WORKERS_DEFAULT".into(),
    queue: "default".into(),
    worker_id,
    concurrency,
})
.handler("example.blocking", handler)
.run()
.await?;
```

Обработчики и их `kind` принадлежат приложению: `tqs` регистрирует команды и файлы, `console-server` — операции LXC/K8s/БД. Добавление нового обработчика не требует изменения сервера или SDK.

### Обработчик

```rust
pub trait TaskHandler: Send + Sync + 'static {
    fn execute(
        &self,
        ctx: TaskContext,
        task: Task,
    ) -> Result<serde_json::Value, TaskError>;
}
```

`TaskContext` содержит:

- `CancellationToken`;
- `task_id`;
- `attempt`;
- `trace_id`;
- метод `is_cancelled()`.

### Ошибки

```rust
pub enum TaskError {
    Cancelled,
    Temporary(String),
    Permanent(String),
}
```

Дополнительно обрабатывать panic через `JoinError`.

### Runtime

Для Rust-воркера:

- 1–2 async worker thread;
- `max_blocking_threads = concurrency`, плюс небольшой резерв при необходимости;
- блокирующие обработчики запускать только через `spawn_blocking`.

### Pull-цикл

1. Захватить `Semaphore` до получения новой задачи.
2. Для долгих blocking-задач использовать batch 1.
3. Зарегистрировать задачу в локальном cancellation registry.
4. Создать `CancellationToken`.
5. Запустить `spawn_blocking`.
6. Параллельно отправлять `Progress` каждые 20 секунд.
7. Дождаться выхода обработчика.
8. Удалить регистрацию.
9. Опубликовать результат/событие и дождаться `PubAck`.
10. Выполнить финальный JetStream-ответ.

Маппинг:

| Результат | Действие |
|---|---|
| `Ok(result)` | `task.succeeded` → `Ack` |
| `Temporary` | `task.retrying` → `Nak(delay)` |
| `Permanent` | DLQ + `task.failed` → `Term` |
| `Cancelled` | Как `Temporary`, согласно Asynq semantics |
| Panic | Как `Temporary` |

При получении отмены не отправлять `Nak` немедленно: дождаться завершения blocking-потока, продолжая отправлять `Progress`.

---

## 11. Go SDK

Публичный API имеет ту же модель `TaskClient` + `TaskInspector` + `Worker` + `Scheduler`, что и Rust SDK.

### Producer и inspector на Go

```go
client, err := taskworker.NewClient(taskworker.ClientConfig{
    GRPCAddr: serverGRPCAddr,
    APIToken: apiToken,
})
if err != nil {
    return err
}

accepted, err := client.Enqueue(ctx, taskworker.TaskSubmission{
    Queue:          "default",
    Kind:           "example.blocking",
    Payload:        map[string]any{"duration_ms": 5000},
    IdempotencyKey: "console-request-42",
})
if err != nil {
    return err
}

result, err := client.Wait(ctx, accepted.TaskID, taskworker.WaitOptions{
    Timeout: time.Minute,
})

inspector := taskworker.NewInspector(client.Config())
task, err := inspector.Get(ctx, accepted.TaskID)
err = inspector.Cancel(ctx, accepted.TaskID)
```

`Wait` не отменяет задачу по истечении ожидания. Правила idempotency и retry совпадают с Rust SDK.

### Создание воркера на Go

```go
worker, err := taskworker.New(taskworker.Config{
    NATSURL:     natsURL,
    Stream:      "JOBS",
    Consumer:    "WORKERS_DEFAULT",
    Queue:       "default",
    WorkerID:    workerID,
    Concurrency: concurrency,
})
if err != nil {
    return err
}
```

Регистрация и запуск:

```go
worker.Handle("example.blocking", func(
    ctx context.Context,
    task taskworker.Task,
) (any, error) {
    for {
        select {
        case <-ctx.Done():
            return nil, taskworker.Cancelled()
        default:
        }

        // Следующий этап работы.
    }
})

err = worker.Run(ctx)
```

Ошибки:

```go
taskworker.Temporary(err)
taskworker.Permanent(err)
taskworker.Cancelled()
```

Требования:

- семафор захватывается до получения задачи;
- каждая задача получает `context.WithCancel`;
- обработчики вызывают `ctx.Done()`;
- panic перехватывается через `recover`;
- heartbeat и `Progress` не зависят от блокирующего обработчика;
- завершение через `context.Context` и `os.Signal`;
- публичное поведение `Ack/Nak/Term/Progress` полностью совпадает с Rust SDK.

---

## 12. Отмена задач

Реализовать отдельно от основной очереди.

Каждый воркер:

1. Подписывается на `tasks.cancel`.
2. Получает `task_id`.
3. Ищет его только в локальном реестре.
4. Вызывает отмену соответствующего token/context.
5. Публикует событие `task.cancel_signal_received`.

Если задача выполняется на другом воркере, команда игнорируется.

Если воркер был отключён от NATS, команда теряется — это ожидаемое best-effort поведение.

В реестре предусмотреть `execution_id`, чтобы одинаковый `task_id`, случайно выполняемый более чем в одном локальном execution, не перезаписывал регистрацию другого execution.

Отмена:

- не удаляет задачу из Stream;
- не делает `Ack` автоматически;
- не останавливает произвольный блокирующий вызов;
- не откатывает внешние side effects;
- не гарантирует терминальный статус `cancelled`;
- после выхода обработчика идёт по обычной retry-политике.

---

## 13. Heartbeat и shutdown

### Heartbeat

Каждый воркер отправляет heartbeat:

- сразу после запуска;
- затем каждые 5 секунд;
- с небольшим jitter, чтобы 2000 контейнеров не отправляли одновременные всплески.

Показывать:

- `capacity`;
- `in_flight`;
- `worker_id`;
- `instance_id`;
- язык SDK;
- очередь;
- время запуска.

### Graceful shutdown

По `SIGTERM` или `SIGINT`:

1. Прекратить pull новых задач.
2. Продолжать heartbeat.
3. Продолжать `Progress`.
4. Дождаться текущих задач до настроенного timeout.
5. Завершить и подтвердить успешные задачи.
6. Для задач, которые можно безопасно прервать, инициировать cooperative cancellation.
7. Не считать удаление `JoinHandle` остановкой blocking-потока.
8. После завершения отправить последний heartbeat со статусом `stopping`, если это предусмотрено контрактом.

Принудительное убийство процессов задач в первую версию не включать.

`TimeoutStopSec` в systemd и termination grace period в оркестраторе должны превышать `WORKER_SHUTDOWN_TIMEOUT` с запасом на завершение процесса. При истечении внутреннего timeout воркер прекращает pull и завершает процесс по явной политике; незавершённые задачи остаются без `Ack` и становятся доступны для повторной доставки после `ack_wait`.

---

## 14. Конфигурация

### Сервер

```text
SERVER_HTTP_ADDR=0.0.0.0:8080
SERVER_GRPC_ADDR=0.0.0.0:50051
SERVER_GRPC_TLS_CERT=
SERVER_GRPC_TLS_KEY=
SERVER_GRPC_MAX_DECODING_MESSAGE_SIZE=4194304
SERVER_GRPC_MAX_ENCODING_MESSAGE_SIZE=4194304
SERVER_GRPC_MAX_CONCURRENT_STREAMS=256
SERVER_GRPC_STREAM_TIMEOUT=1h
SERVER_API_TOKEN=change-me
CENTRIFUGO_URL=ws://centrifugo:8000/connection/websocket
CENTRIFUGO_API_TOKEN=
NATS_URL=nats://nats-1:4222,nats://nats-2:4222,nats://nats-3:4222
DATABASE_URL=postgres://...
NATS_REPLICAS=3
NATS_JOBS_MAX_BYTES=-1
NATS_QUEUES=default:2000
SHUTDOWN_TIMEOUT=30s
LOG_FORMAT=json
```

### Воркер

Воркер разворачивается в LXC- или Docker-контейнере и читает TOML-файл
(путь передаётся аргументом командной строки, по умолчанию `config.toml`):

```toml
nats_url = "nats://nats-1:4222"
queue = "default"
concurrency = 1

# необязательные параметры и их значения по умолчанию:
# worker_id = "<hostname контейнера>"
# stream = "JOBS"
# consumer = "WORKERS_<QUEUE>"        # WORKERS_DEFAULT для queue = "default"
# ack_wait = "60s"
# heartbeat_interval = "5s"
# shutdown_timeout = "30s"
# log_format = "json"
# create_consumer = true        # false в production после server provision
# update_request_path = ""     # путь для systemd self-update в LXC
```

`SERVER_GRPC_ADDR` и `SERVER_API_TOKEN` нужны при использовании `TaskClient`/`TaskInspector`; consumer-only воркеру достаточно NATS-конфигурации. В локальном профиле durable-консьюмер очереди воркер создаёт сам при подключении; в production `create_consumer=false`, а `server provision` создаёт consumer по `NATS_QUEUES=queue:total_capacity`. `max_ack_pending` и `max_waiting` рассчитываются от суммарной ёмкости (≈1.5×).

Валидация при старте:

- `concurrency >= 1`;
- `worker_id` непустой;
- queue безопасен для NATS subject;
- Stream и Consumer существуют;
- обработчиков для очереди больше нуля;
- конфигурация Rust и Go интерпретируется одинаково.

---

## 15. Наблюдаемость и безопасность

### Метрики

```text
tasks_received_total
tasks_published_total
tasks_succeeded_total
tasks_failed_total
tasks_retried_total
task_duration_seconds
worker_in_flight
worker_concurrency
worker_heartbeat_total
cancel_signals_sent_total
cancel_signals_received_total
grpc_requests_total
grpc_request_duration_seconds
grpc_active_streams
grpc_stream_events_total
nats_reconnects_total
jetstream_redeliveries_total
outbox_pending
event_projector_lag
```

### Логи

Структурированные JSON-поля:

```text
task_id
event_id
queue
kind
worker_id
instance_id
attempt
trace_id
duration_ms
error_type
```

Не записывать чувствительный payload в логи по умолчанию.

### NATS permissions

Сервер:

- publish в `jobs.submit.>`;
- publish в `tasks.cancel`;
- subscribe на `workers.heartbeat.*`;
- consume из `TASK_EVENTS`;
- доступ к DLQ-администрированию.

Воркер:

- pull только из назначенного Consumer;
- publish в `tasks.events.>`;
- publish heartbeat;
- subscribe на `tasks.cancel`;
- без прав создания и изменения Stream/Consumer.

Provision выполняется отдельными административными учётными данными.

---

## 16. Тестирование

### Контрактные тесты

- JSON Schema валидирует примеры;
- Rust сериализация совместима с Go;
- Go сериализация совместима с Rust;
- golden JSON files одинаково читаются обоими SDK;
- неизвестные необязательные поля не ломают старые версии.

### Интеграционные тесты

Поднять PostgreSQL и NATS в Docker Compose.

Проверить:

1. Создание задачи через API.
2. Outbox публикует задачу.
3. Rust-воркер выполняет задачу.
4. Go-воркер выполняет задачу.
5. Результат появляется в PostgreSQL.
6. API возвращает результат.
7. Временная ошибка вызывает retry.
8. Постоянная ошибка попадает в DLQ.
9. После пятой доставки задача попадает в архив/DLQ.
10. `Progress` предотвращает redelivery долгой задачи.
11. Блокирующий обработчик не останавливает heartbeat.
12. Конкурентность никогда не превышает настройку.
13. Отмена активной Go-задачи отменяет `context.Context`.
14. Отмена активной Rust-задачи отменяет `CancellationToken`.
15. Отмена задачи на другом воркере игнорируется локально.
16. Graceful shutdown прекращает получение новых задач.
17. Повторная обработка события не дублирует запись в БД.
18. Повторный `Idempotency-Key` не создаёт вторую задачу.
19. TQS-адаптер выполняет async/sync bash-команду и возвращает `stdout`, `stderr` и `exit_code`.
20. Таймаут синхронного ожидания не отменяет задачу без явного cancel-запроса.
21. Задача доставки файла проверяет `sha256`, атомарно заменяет файл и не превышает лимит payload NATS.
22. Групповая команда агрегирует успех, частичный успех и ошибки; её повтор не дублирует дочерние задачи.
23. Несколько реплик scheduler не создают дубликаты одного срабатывания cron.
24. При `SIGTERM` воркер прекращает pull, продолжает `Progress` и подтверждает завершённую долгую задачу.
25. Legacy list/search возвращает корректные идентификаторы с pagination, а `GET /api/v2/server/{name}` находит online-воркер по очереди.
26. Legacy `DELETE` отменяет активную задачу и создаёт tombstone без удаления audit-истории.
27. Multipart upload возвращает 204, соблюдает `replace = false` и завершается по timeout без зависшего HTTP-запроса.
28. Live stdout/stderr сохраняют порядок и `selfUID`; недоступность Centrifugo не меняет результат команды.
29. Обновление одного/всех воркеров проверяет version/checksum, применяет разрешённые concurrency/NATS_URL, пересчитывает consumer limits и продолжает rollout после reconnect.
30. Занятая основная очередь не блокирует `<queue>-environment`; лимиты concurrency соблюдаются независимо.
31. Timeout/cancel завершает всю процессную группу, временный скрипт удаляется, сохранённый вывод ограничен и помечен как truncated.
32. Legacy defaults, `pollingTime`, mapping статусов и поля `msg/err/lastError/status` совпадают с `tqs`.
33. Rust `TaskClient` ставит задачу с idempotency key, а Go-воркер выполняет её собственным обработчиком без изменения сервера.
34. Go `TaskClient` ставит задачу, а Rust-воркер выполняет её; `TaskInspector` возвращает статус и результат.
35. gRPC retry enqueue с одним idempotency key не создаёт дубликат; timeout `Wait` не отменяет задачу.
36. Reference-интеграции `console-server` и `tqs` создают воркеров через оба SDK, регистрируют собственные `kind` и проходят cross-language сценарии producer/consumer.
37. `GET /v1/tasks` применяет фильтры queue/status/kind и сохраняет корректный порядок cursor pagination без дублей и пропусков.
38. gRPC `Enqueue/Get/List/Cancel` имеют семантику REST и возвращают корректные status codes и typed errors в обоих SDK.
39. `Watch` доставляет текущее состояние и события без polling, возобновляется по `event_id` и не допускает дубликатов после reconnect.
40. SDK переиспользует gRPC-канал, соблюдает deadline и flow control; медленный `Watch`-клиент не блокирует обработку других задач.

### Reliability-тесты

Обязательные сценарии:

- убить воркер после получения задачи, но до `Ack`;
- убить воркер после выполнения side effect, но до `Ack`;
- убить воркер после публикации результата, но до `Ack`;
- перезапустить сервер с непустым outbox;
- перезапустить NATS-ноду;
- временно разорвать соединение воркера с NATS;
- одновременно завершить 10% воркеров;
- отменить задачу одновременно с её успешным завершением.

Критерий — отсутствие потерянных принятых задач. Повторная доставка допускается.

### Нагрузочные тесты

На staging:

- 2000 реальных LXC-контейнеров;
- `concurrency = 1`, затем отдельный тест с большим `C`;
- 2000 NATS-подключений;
- около 400 heartbeat/с при интервале 5 секунд;
- массовый запуск и reconnect с jitter;
- очередь из большого backlog;
- `max_ack_pending` и `max_waiting` не ограничивают запланированную ёмкость;
- heartbeat остаётся своевременным при полностью занятых blocking-пулах;
- gRPC enqueue/get имеет измеренные throughput и p95/p99 latency при переиспользовании соединений; результат сравнивается с REST baseline;
- одновременные `Watch`-streams и массовый reconnect не исчерпывают память сервера и соблюдают flow control.

---

## 17. Порядок выполнения для Kimi Code

Выполнять последовательно, не переходя к следующему этапу без работающих проверок предыдущего.

### Этап 1. Каркас

- Создать workspace и структуру каталогов.
- Добавить Docker Compose: NATS, PostgreSQL, server, example workers.
- Настроить форматирование, линтеры и тесты.
- Добавить конфигурацию и structured logging.

Проверка:

```bash
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test --workspace
go test ./...
```

### Этап 2. Контракты

- Написать JSON Schema и OpenAPI.
- Добавить Protobuf `TaskService` и `WorkerService`, включая `Watch` с resume по `event_id`.
- Сгенерировать Rust- и Go-структуры и gRPC-клиенты из одного Protobuf-источника.
- Добавить cross-language golden tests и compatibility-тесты Protobuf.

### Этап 3. Provision и PostgreSQL

- Реализовать миграции.
- Реализовать `server provision`.
- Создать все Stream, Consumer и DLQ.
- Добавить локальные и production-параметры репликации.

### Этап 4. Сервер

- Реализовать HTTP API.
- Реализовать gRPC `TaskService` и `WorkerService` на тех же application services, включая `Watch`, TLS, deadlines и flow control.
- Реализовать Outbox Publisher.
- Реализовать Event Projector.
- Реализовать heartbeat monitor.
- Добавить health endpoints и метрики.

### Этап 5. Rust SDK

- `TaskClient` для enqueue/wait и `TaskInspector` для get/list/cancel через gRPC, включая `Watch`, idempotency и typed errors.
- Пример приложения, которое одновременно создаёт client и воркера с собственным обработчиком.
- Pull consumer.
- Semaphore.
- Blocking runner.
- `Ack/Nak/Term/Progress`.
- Cancellation registry.
- Heartbeat.
- Graceful shutdown.
- Пример `rust-worker`.

### Этап 6. Go SDK

- Повторить поведение Rust SDK, включая `TaskClient`, `TaskInspector`, `Wait` и idempotency.
- Добавить пример создания producer и воркера с собственным обработчиком.
- Использовать `context.Context`.
- Добавить semaphore, cancellation, heartbeat и shutdown.
- Добавить пример `go-worker`.

### Этап 7. Надёжность

- Retry с задержкой.
- DLQ.
- Обработка panic.
- Идемпотентность API и Event Projector.
- Reconnect и backoff.
- Manual requeue из DLQ для восстановления после устранения постоянной ошибки.
- Все reliability-тесты.

### Этап 8. Эксплуатация

- Systemd unit для LXC с `Restart=always`, backoff и корректным `TimeoutStopSec`.
- Профиль одной очереди на процесс и шаблон запуска нескольких реплик.
- Примеры переменных окружения.
- Настройка NATS TLS и permissions.
- Атомарная замена бинарника с проверкой `sha256`, подтверждением запуска heartbeat и откатом при неуспешной проверке.
- Runbook по добавлению очереди, воркера и нового `kind`.
- Нагрузочные сценарии и dashboard.

### Этап 9. Совместимость со сценариями `console-server` и `tqs`

- Создать reference-интеграции `console-server` и `tqs`, которые используют `TaskClient`/`TaskInspector` через gRPC и создают собственных воркеров через Rust и Go SDK по модели Asynq.
- Доказать обе cross-language комбинации: Rust producer → Go worker и Go producer → Rust worker; новые доменные `kind` не требуют изменений сервера.
- Добавить версионированные payload-схемы `shell.command`, `shell.script` и доставки файлов с `artifact_url + sha256`, а также схемы live-лога и результата команды.
- Для клиентов без миграции на SDK реализовать TQS-совместимый HTTP-адаптер и его OpenAPI для async/sync команд, multipart upload, получения статуса, list/search, delete с tombstone, поиска сервера и обновления воркеров.
- Расширить paginated `GET /v1/tasks` legacy-фильтром `commandContains` через безопасное поисковое представление команды.
- Добавить обработчики команд с `cwd`, env allowlist, execution timeout, `stdout/stderr/exit_code`, завершением процессной группы и гарантированной очисткой временных скриптов.
- Реализовать bounded live-логи с sequence number и `selfUID`, ограничение сохраняемого вывода и независимость финального результата от Centrifugo.
- Поддержать независимые основную и `<queue>-environment` очереди с собственными consumer/concurrency.
- Расширить heartbeat `artifact_sha256`; реализовать rollout до подтверждённых version/checksum и разрешённые изменения concurrency/NATS_URL.
- Реализовать fan-out групповых команд с идемпотентными дочерними задачами и агрегированным результатом.
- Добавить отдельный scheduler с явной timezone и защитой от дублей при нескольких репликах.
- Сохранить mapping `app_uid ↔ task_id` на стороне `console-server` и проверить отображение событий в его Centrifugo-каналы.
- Написать migration guide по очередям `db/k8s/slim/pull/command/autotest`, hostname- и environment-очередям, QAR artifacts и переходу с Asynq `MaxRetry(0)` на retry/DLQ.
- Покрыть сценарии интеграционными тестами 19–36 и compatibility-тестами legacy JSON.

После каждого этапа Kimi Code должен:

1. Запустить соответствующие тесты.
2. Исправить ошибки.
3. Показать краткий список изменённых компонентов.
4. Не оставлять `TODO`, заглушки или неработающие публичные методы в завершённом этапе.
5. Не менять контракт без обновления JSON Schema и тестов совместимости.

---

## 18. Definition of Done

Система считается завершённой, когда:

- сервер принимает задачу и возвращает `202`;
- принятая задача не теряется при перезапуске сервера;
- Rust- и Go-воркеры обрабатывают одну или несколько очередей; профиль по умолчанию — одна очередь на процесс;
- воркеры не требуют изменения сервера при добавлении нового проекта;
- конкурентность настраивается отдельно для каждой очереди каждого LXC;
- блокирующая задача не мешает NATS, heartbeat и отмене;
- долгая задача не перераспределяется, пока отправляется `Progress`;
- падение воркера приводит к повторной доставке;
- отмена соответствует best-effort модели Asynq;
- результат доступен через REST и gRPC API;
- постоянно невыполняемые задачи попадают в DLQ;
- повторные события не портят состояние PostgreSQL;
- `console-server` и `tqs` создают собственных воркеров через Rust и Go SDK, а producer/inspector работают через gRPC API по модели Asynq;
- все integration, interoperability и reliability-тесты проходят;
- TQS-адаптер поддерживает async/sync команды, upload, list/search, delete и worker API; групповые задачи, rollout и scheduler проходят тесты 19–36;
- staging-тест подтверждает работу с 2000 LXC-воркерами;
- документация содержит пример создания нового воркера на Rust и Go.