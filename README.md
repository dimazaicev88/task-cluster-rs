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

`PROVISION_QUEUES` задаёт очереди и суммарную concurrency их воркеров через запятую,
например `default:2000,critical:500`. Размер `JOBS` ограничивается через
`NATS_JOBS_MAX_BYTES` (`-1` — без ограничения). Миграции из `migrations/` применяются
при первом запуске PostgreSQL.

Поднимаются NATS (с JetStream), PostgreSQL, одноразовый `provision`,
`server` и один экземпляр `rust-worker`. Масштабирование воркеров:

```bash
docker compose -f deploy/docker-compose.yaml up --scale rust-worker=4
```
