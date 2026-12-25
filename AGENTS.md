# AGENTS.md

## Обзор проекта

`task-cluster-rs` (`task-platform` в README) — распределённая платформа выполнения задач. Сервер на Rust предоставляет REST и gRPC API, PostgreSQL хранит состояние и аудит, NATS JetStream доставляет задачи и события, Centrifugo передаёт события клиентам. Воркеры регистрируют обработчики доменных типов задач (`kind`) через SDK.

Основные документы:

- `README.md` — краткие команды проверки и локальный запуск.
- `plan.md` — подробные требования, протоколы, ресурсы NATS, API, конфигурация и критерии готовности.
- `roadmap.md` — фактический статус этапов; сверяйте его с кодом перед реализацией новых возможностей.
- `deploy/RUNBOOK.md` — production-развёртывание, LXC/systemd, очереди, TLS, обновления и нагрузочные проверки.

Сервер, Rust SDK и reliability-механизмы реализованы. В Go-модуле сейчас есть типы протокола, сгенерированные gRPC-клиенты и contract/interoperability-тесты; Go runtime воркера относится к незавершённому этапу 6. Пример Go API в `deploy/RUNBOOK.md` — спецификация будущего API, а не работающий код. Этап 9 (`console-server`/`tqs`) и staging-проверка 2000 LXC также не завершены.

## Структура репозитория

- `Cargo.toml`, `Cargo.lock` — корень Cargo workspace, общие версии Rust-зависимостей. Члены: `common`, `contracts`, `server`, `worker-sdk`, `rust-worker`, `taskcluster-load`.
- `rustfmt.toml` — Rust edition 2024 для форматирования.
- `go.work`, `go/worker-sdk/go.mod` — Go workspace и модуль `github.com/dimazaicev88/task-cluster-rs/go/worker-sdk`, Go 1.23.
- `crates/common/` — NATS reconnect/auth/TLS, exponential backoff, разбор длительностей и `tracing`.
- `crates/contracts/` — общие Rust-типы JSON-протокола, JSON Schema, golden JSON/Protobuf, OpenAPI и исходные `.proto`. `build.rs` генерирует Rust gRPC-типы через vendored `protoc`, системный `protoc` для Rust-сборки не нужен.
- `crates/server/` — библиотека и бинарник `server`:
  - `api/`, `grpc/` — REST и gRPC адаптеры;
  - `services/tasks.rs`, `services/workers.rs` — общая логика приложения для обоих API;
  - `db/` — SQLx-запросы к задачам, outbox и событиям;
  - `services/outbox_publisher.rs`, `event_projector.rs`, `heartbeat_monitor.rs`, `dlq_manager.rs` — фоновые компоненты;
  - `nats/provision.rs` — декларативное создание/обновление JetStream-ресурсов;
  - `domain.rs`, `state.rs`, `metrics.rs`, `config.rs` — модель, общее состояние, Prometheus-метрики и ENV-конфигурация.
- `crates/worker-sdk/` — публичные `TaskClient`, `TaskInspector`, `Worker`, `WorkerConfig`, `TaskHandler`, `TaskContext`, `TaskError`; pull-циклы, heartbeat, cooperative cancellation, retry/DLQ и graceful shutdown. Отдельный бинарник `taskcluster-worker-update` выполняет атомарное обновление с проверкой SHA-256 и rollback.
- `go/worker-sdk/` — Go-структуры протокола и сгенерированные файлы в `gen/`; не редактируйте сгенерированные `.pb.go` вручную.
- `examples/rust-worker/` — пример приложения с обработчиками `example.echo` и `example.blocking`, полный комментированный `config.toml`.
- `migrations/` — последовательные SQL-миграции PostgreSQL; `server::db::connect` применяет их через `sqlx::migrate!`.
- `tests/load/` — Cargo-пакет `taskcluster-load` с gRPC/REST benchmark и Python-сценарий staging. Каталоги `tests/integration`, `tests/interoperability`, `tests/reliability` пока являются зарезервированными местами; действующие integration/reliability-тесты находятся в `crates/server/tests/` и `crates/worker-sdk/tests/`.
- `deploy/` — Docker Compose, Dockerfile, примеры ENV, NATS permissions, Centrifugo, systemd/LXC и Grafana.

## Runtime-архитектура и инварианты

1. `POST /v1/tasks` и gRPC `Enqueue` валидируют задачу, создают UUIDv7 и в одной PostgreSQL-транзакции пишут `tasks` и `outbox`. `Idempotency-Key`/idempotency key предотвращает дубли; REST отвечает `202`.
2. Outbox Publisher выбирает записи через `FOR UPDATE SKIP LOCKED`, публикует envelope в `jobs.submit.<queue>`, ждёт JetStream `PubAck` и использует стабильный `Nats-Msg-Id` при повторах.
3. `server provision` создаёт streams `JOBS`, `TASK_EVENTS`, `JOBS_DLQ`, consumer `SERVER_EVENT_PROJECTOR` и durable pull-consumers `WORKERS_<QUEUE>`. Для production ёмкости задаются в `NATS_QUEUES` как `queue:capacity`; `max_ack_pending` и `max_waiting` равны `ceil(1.5 * capacity)`. Стандартные `ack_wait=60s`, `max_deliver=5`; локально `NATS_REPLICAS=1`, в production-примерах `3`.
4. Rust worker получает задачи batch size 1, захватывает semaphore до получения сообщения и запускает синхронный `TaskHandler` в `spawn_blocking`. Для каждой очереди задаются собственные consumer и concurrency. Heartbeat публикуется в `workers.heartbeat.<worker_id>` каждые 5 секунд по умолчанию; `Progress` продлевает аренду каждые 20 секунд независимо от blocking-обработчика.
5. Успех публикует `task.succeeded` и делает `Ack`; `Temporary`, `Cancelled` и panic дают retry с backoff и `Nak`; `Permanent`, отсутствующий handler и исчерпание попыток сохраняют задачу в DLQ, публикуют `task.failed` и делают `Term`. События идут в `tasks.events.<task_id>` с `Nats-Msg-Id=<event_id>`.
6. Event Projector идемпотентно сохраняет события по `event_id`, транзакционно обновляет задачу и подтверждает сообщение только после commit. Терминальные статусы `succeeded`, `failed`, `archived` нельзя перезаписать запоздалым событием. События также отправляются в Centrifugo.
7. Отмена (`tasks.cancel`) и команды обновления (`workers.update`, `workers.update.<worker_id>`) используют Core NATS и являются best-effort/cooperative. Они не сохраняются для offline-воркеров. Ручной requeue из DLQ выполняется через API с audit-событием и идемпотентной повторной публикацией.

Основные REST-маршруты: задачи `/v1/tasks`, `/v1/tasks/{task_id}`, `/cancel`, `/requeue`; воркеры `/v1/workers`, `/v1/workers/{worker_id}` и `/update`; служебные `/health/live`, `/health/ready`, `/metrics`. Полный контракт находится в `crates/contracts/openapi.yaml` и `crates/contracts/proto/taskcluster/v1/`. gRPC `Watch` поддерживает восстановление через `resume_after_event_id`.

## Сборка и локальный запуск

Используйте Rust с поддержкой edition 2024 и Go 1.23. В репозитории нет `rust-toolchain` или отдельного Makefile/Taskfile.

```bash
cargo build --workspace
cargo build --release -p server
cargo build --release -p rust-worker
cargo build --release -p worker-sdk --bin taskcluster-worker-update
```

Сервер читает ENV и `.env` из текущего каталога. Обязательный для `run` параметр — `DATABASE_URL`. По умолчанию HTTP слушает `0.0.0.0:8080`, gRPC — `0.0.0.0:50051`. Примеры всех параметров: `deploy/server.env.example`, `deploy/provision.env.example`, `deploy/lxc/worker.env.example`.

При запуске вне Compose сначала подготовьте PostgreSQL и NATS, затем выполните:

```bash
cargo run -p server -- provision
cargo run -p server -- run
cargo run -p rust-worker -- examples/rust-worker/config.toml
```

Для production перед `provision` задайте `NATS_QUEUES`; воркер запускайте с `WORKER_CREATE_CONSUMER=false`. В локальном профиле воркер может создавать consumer самостоятельно.

Полный локальный стек:

```bash
docker compose -f deploy/docker-compose.yaml up --build
# Масштабирование воркеров:
docker compose -f deploy/docker-compose.yaml up --scale rust-worker=4
```

Compose поднимает NATS 2.15.4 с JetStream, PostgreSQL 19, одноразовый `provision`, Centrifugo 6.9.1, `server` и `rust-worker`. Миграции также монтируются в каталог инициализации PostgreSQL. `deploy/rust.Dockerfile` собирает выбранный workspace-пакет через build arg `PACKAGE`.

## Проверки и тестирование

Стандартный набор из корня репозитория:

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
go test ./go/worker-sdk/...
go vet ./go/worker-sdk/...
gofmt -l go/
```

`gofmt -l go/` должен ничего не выводить. Из `go/worker-sdk` допустимо `go test ./...` и `go vet ./...`; `go test ./...` из корня не охватывает модуль через текущий `go.work`.

`cargo test --workspace` запускает unit- и contract-тесты, но пропускает сценарии с `#[ignore]`. Для них нужны реальные NATS с JetStream и PostgreSQL:

```bash
TEST_NATS_URL=nats://127.0.0.1:4222 \
TEST_DATABASE_URL=postgres://task:task@127.0.0.1:5432/task_platform \
cargo test -p server --test e2e -- --ignored --nocapture --test-threads=1

TEST_NATS_URL=nats://127.0.0.1:4222 \
TEST_DATABASE_URL=postgres://task:task@127.0.0.1:5432/task_platform \
cargo test -p worker-sdk --test stage5 -- --ignored --nocapture --test-threads=1

TEST_NATS_URL=nats://127.0.0.1:4222 \
TEST_DATABASE_URL=postgres://task:task@127.0.0.1:5432/task_platform \
cargo test -p worker-sdk --test worker_updates -- --ignored --nocapture --test-threads=1
```

Эти тесты используют фиксированные локальные порты, а server e2e очищает таблицы тестовой БД; не запускайте их параллельно на общем окружении. Дополнительный `TEST_CENTRIFUGO_URL` включает проверку публикаций Centrifugo в server e2e.

Reliability-сценарий дополнительно вызывает `docker restart` для заданного контейнера:

```bash
TEST_NATS_URL=nats://127.0.0.1:4222 \
TEST_DATABASE_URL=postgres://task:task@127.0.0.1:5432/task_platform \
TEST_NATS_CONTAINER=task-platform-nats-1 \
cargo test -p worker-sdk --test reliability -- --ignored --nocapture --test-threads=1
```

Go interoperability-тест пропускается без ENV и требует уже запущенный и provisioned сервер:

```bash
TEST_NATS_URL=nats://127.0.0.1:4222 \
TEST_SERVER_GRPC_ADDR=127.0.0.1:50051 \
go test ./go/worker-sdk/ -run TestGoWorkerEndToEnd -v
```

Contract-тесты проверяют JSON Schema, Rust/Go round-trip общих golden-файлов, Protobuf и числовые gRPC status codes. Unit-тесты размещены рядом с кодом в `#[cfg(test)]`; сценарные Rust-тесты — в `tests/` соответствующего crate. После изменений запускайте тесты затронутого пакета и полный стандартный набор.

Benchmark и staging-команды с параметрами описаны в `deploy/RUNBOOK.md`. Базовый benchmark:

```bash
cargo run --release -p taskcluster-load --bin grpc_benchmark
```

## Конвенции разработки

- Документация и комментарии в проекте преимущественно на русском; сохраняйте этот язык. Идентификаторы, тексты ошибок и структурированные log-сообщения преимущественно на английском, как в окружающем коде.
- Используйте `cargo fmt` и существующий стиль rustfmt; Clippy должен проходить с `-D warnings`. Go-код форматируйте через `gofmt`.
- Общие Rust-зависимости объявляйте в `[workspace.dependencies]`, а в пакетах подключайте через `.workspace = true`, если соответствующая зависимость уже централизована.
- При изменении wire-контракта синхронно обновляйте `.proto`, Rust/Go-структуры, JSON Schema, golden-файлы, OpenAPI и тесты совместимости. Неизвестные необязательные JSON-поля протокола должны игнорироваться старыми реализациями. Текущая `SCHEMA_VERSION` — `1`; ломающие изменения требуют версионирования.
- Rust Protobuf-генерация происходит автоматически при сборке. Для Go после изменения `.proto` выполните `go generate ./...` из `go/worker-sdk`; directive находится в `doc.go` и требует `protoc`, `protoc-gen-go`, `protoc-gen-go-grpc`.
- TOML-конфигурация воркера использует `deny_unknown_fields`; новые параметры нужно явно добавить в `WorkerConfig`, defaults, ENV-overrides при необходимости, пример `config.toml` и тесты валидации.
- Новый доменный `kind` реализуется в приложении-воркере через `Worker::handler`; менять сервер или SDK для этого не требуется. Добавьте версионированную payload-схему в `crates/contracts/tasks/`.
- Доставка допускает повторы. Доменные side effects должны быть идемпотентными; длительные handlers должны проверять `ctx.is_cancelled()`. Используйте `TaskError::{Temporary, Permanent, Cancelled}` для явного выбора retry/DLQ/cancellation-поведения.
- Очереди и worker ID — один NATS subject token из ASCII-букв/цифр, `-` и `_`. Не вводите точки, пробелы или wildcards в имена очередей.
- Изменения SQL-схемы оформляйте новой последовательной миграцией в `migrations/` и проверяйте на реальном PostgreSQL integration-тестом.

## Безопасность и эксплуатация

- Не добавляйте реальные пароли, токены, ключи или `.env` в коммит. `.gitignore` содержит только `/target` и `.idea`, поэтому `.env` не игнорируется автоматически. Используйте `deploy/*.example` как шаблоны с placeholder-значениями.
- Не записывайте чувствительные task payload и credentials в логи. Для `tracing` используйте идентификаторы задачи/воркера, queue, kind, attempt, trace ID и класс ошибки.
- `SERVER_API_TOKEN` включает общий Bearer-auth для REST и gRPC; пустое значение отключает проверку и предназначено для локальной разработки. gRPC TLS требует одновременно `SERVER_GRPC_TLS_CERT` и `SERVER_GRPC_TLS_KEY`.
- NATS production-конфигурация разделяет роли server, provision и worker. Выдавайте provision credentials только одноразовой команде provision; runtime-воркеру нужны права лишь на свои heartbeat/update subjects и consumer. Используйте `tls://`, `NATS_USER`, `NATS_PASSWORD`, `NATS_CA_CERT`.
- В production обновления размещайте на HTTPS и проверяйте SHA-256. Systemd self-update использует отдельный path/service, атомарную замену, heartbeat-подтверждение и rollback; сценарии находятся в `crates/worker-sdk/src/bin/taskcluster-worker-update.rs` и `deploy/systemd/`.
- Стандартный LXC-профиль — один процесс на очередь; реплики очереди разделяют durable consumer. Имена формируйте через `deploy/lxc/queue-name.sh`. После изменения реплик или concurrency пересчитайте суммарную capacity и повторите `server provision`.
- Systemd units включают restart/backoff, `NoNewPrivileges`, `PrivateTmp`, `ProtectHome`, `ProtectSystem=strict` и ограниченные `ReadWritePaths`. При изменении `WORKER_SHUTDOWN_TIMEOUT` сохраняйте запас `TimeoutStopSec`.
- Метрики доступны в Prometheus-формате на `/metrics`; dashboard — `deploy/grafana/dashboards/task-cluster.json`, provisioning — `deploy/grafana/provisioning/`.

CI-конфигурации в репозитории нет; перечисленные локальные команды являются основным проверочным набором.
