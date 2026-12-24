# task-platform

Распределённый сервер задач: HTTP API на Rust (Axum), доставка через NATS JetStream,
состояние в PostgreSQL, воркеры на Rust и Go (до 2000 LXC).

Требования и архитектура — [plan.md](plan.md), ход работ — [roadmap.md](roadmap.md).

## Структура

```text
crates/server       HTTP-сервер и фоновые сервисы (бинарник `server`)
crates/worker-sdk   Rust SDK для воркеров
go/worker-sdk       Go SDK для воркеров
examples/rust-worker   пример воркера на Rust SDK
crates/contracts    Rust-структуры протокола, JSON Schema и OpenAPI
migrations/         миграции PostgreSQL (Этап 3)
deploy/             docker-compose, nats, lxc, systemd
tests/              integration / interoperability / reliability / load
```

## Проверки

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
go test ./go/worker-sdk/...   # или `go test ./...` из каталога go/worker-sdk
go vet ./go/worker-sdk/...
gofmt -l go/
```

## Локальный запуск

```bash
docker compose -f deploy/docker-compose.yaml up --build
```

Одноразовый `provision` создаёт в NATS стримы `JOBS`, `TASK_EVENTS`, `JOBS_DLQ` и
консьюмер проектора событий. Размер `JOBS` ограничивается через
`NATS_JOBS_MAX_BYTES` (`-1` — без ограничения). Миграции из `migrations/` применяются
при первом запуске PostgreSQL.

Воркер читает настройки из TOML-файла (в compose —
[deploy/rust-worker.config.toml](deploy/rust-worker.config.toml), монтируется в
контейнер): очередь, concurrency и остальные параметры. В локальном профиле
durable-консьюмер создаётся воркером. В production consumer создаёт `server provision`
по суммарной ёмкости из `NATS_QUEUES`, а воркер запускается с `WORKER_CREATE_CONSUMER=false`.
Пример файла со всеми опциями — [examples/rust-worker/config.toml](examples/rust-worker/config.toml).

Поднимаются NATS (с JetStream), PostgreSQL, одноразовый `provision`,
`server` и один экземпляр `rust-worker`. Масштабирование воркеров:

```bash
docker compose -f deploy/docker-compose.yaml up --scale rust-worker=4
```

## Эксплуатация

[Systemd/LXC runbook](deploy/RUNBOOK.md) описывает именование очередей, реплики,
NATS TLS и отдельные роли server/worker/provision, gRPC TLS, самообновление с
подтверждением heartbeat и откатом, добавление новых `kind` на Rust/Go, dashboard
и staging-нагрузочные проверки. Примеры окружения находятся в
`deploy/server.env.example`, `deploy/provision.env.example` и `deploy/lxc/`.

Grafana dashboard: `deploy/grafana/dashboards/task-cluster.json`.
gRPC/REST benchmark: `cargo run --release -p taskcluster-load --bin grpc_benchmark`.
