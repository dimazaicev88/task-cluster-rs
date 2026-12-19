# Roadmap: распределённый сервер задач

Источник требований: [plan.md](plan.md). Нумерация этапов совпадает с разделом 17 plan.md, добавлен подготовительный Этап 0 для приведения текущего репозитория в рабочее состояние.

Статусы: `[ ]` — не выполнен, `[x]` — выполнен.

## Этап 0. Подготовка репозитория

Исходное состояние: код не компилировался (4 ошибки E0425), структура не соответствовала monorepo из раздела 4 plan.md, часть зависимостей была лишней.

- [x] Починить сборку `src/main.rs`: определить недостающие `stream`, `execute`, `hostname`, `worker_heartbeat` либо удалить недописанный код (`cargo check` давал 4 ошибки E0425)
- [x] Удалить неиспользуемую зависимость `nats = "0.26.0"` из `Cargo.toml` (cargo помечал её как unused, используется только `async-nats`)
- [x] Разнести существующий код по будущим модулям: pull-воркер → `src/worker/` (задел `crates/worker-sdk`), создание stream → `src/server/nats/provision.rs` (задел `crates/server/src/nats/provision.rs`); выделение самих crates — Этап 1
- [x] Привести переменные конфигурации `src/config/mod.rs` к разделу 14 plan.md (`SERVER_HTTP_ADDR`, `NATS_URL`, `DATABASE_URL`, `NATS_REPLICAS`, `SHUTDOWN_TIMEOUT`, `LOG_FORMAT`)
- [x] Дописать в plan.md пробелы, выявленные при анализе: механизм детекта исчерпания `max_deliver` (JetStream advisories `$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES`), параметры consumer'а `SERVER_EVENT_PROJECTOR`, машина состояний задачи (терминальный статус не перезаписывается запоздалыми событиями), аутентификация HTTP API

Проверка: `cargo check --all-targets` проходит без ошибок и предупреждений; дополнительно чистые `cargo clippy --all-targets -- -D warnings` и `cargo fmt --check`.

## Этап 1. Каркас

- [x] Преобразовать репозиторий в Cargo workspace: `crates/server`, `crates/worker-sdk` (+ `examples/rust-worker` третьим членом workspace)
- [x] Инициализировать Go workspace: `go.work`, `go/worker-sdk/go.mod`
- [x] Создать структуру каталогов из раздела 4 plan.md: `crates/contracts/`, `migrations/`, `deploy/`, `tests/`, `examples/`
- [x] Docker Compose (`deploy/docker-compose.yaml`): NATS, PostgreSQL, server, example workers. Написан, но не запускался: на машине нет docker. Сервис `go-worker` добавляется в Этапе 6
- [x] Конфигурация сервера и воркера с валидацией при старте (раздел 14 plan.md)
- [x] Structured logging: `tracing`, JSON-формат, поля из раздела 15 plan.md, без чувствительных payload
- [x] Настроить форматирование и линтеры: `rustfmt` (`rustfmt.toml`), `clippy`, `go vet`, `gofmt`

Проверка:

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
go test ./go/worker-sdk/...   # или `go test ./...` из каталога go/worker-sdk
go vet ./go/worker-sdk/...
gofmt -l go/
```

Примечание: `go test ./...` из корня репозитория не работает — корневой каталог не входит в Go-модули (`go.work`), префикс паттерна должен начинаться с каталога модуля.

## Этап 2. Контракты

- [x] JSON Schema: `task-envelope-v1`, `task-event-v1`, `task-result-v1`, `cancel-request-v1`, `worker-heartbeat-v1`
- [x] Примеры `crates/contracts/examples/` (task, event, heartbeat) и схемы payload `crates/contracts/tasks/` (example-echo, example-blocking)
- [x] OpenAPI `crates/contracts/openapi.yaml` для всех endpoint'ов раздела 8 plan.md
- [x] Rust-структуры протокола (serde, неизвестные поля игнорируются)
- [ ] Go-структуры протокола
- [ ] Cross-language golden tests: Rust↔Go сериализация, общие golden JSON files (Rust golden tests добавлены, Go-часть отложена)
- [x] Тест совместимости: неизвестные необязательные поля не ломают старые версии
- [x] Контракт обновления воркеров: `worker-update-v1.schema.json` (`version`, `artifact_url`, `sha256`, фильтры `queue`/`language`), поле `version` в схеме heartbeat, endpoint'ы обновления в OpenAPI

Проверка: контрактные тесты из раздела 16 plan.md зелёные.

## Этап 3. Provision и PostgreSQL

- [ ] Миграции: `0001_create_tasks.sql`, `0002_create_outbox.sql`, `0003_create_task_events.sql` (схемы из раздела 7 plan.md)
- [ ] Команды сервера: `server provision` и `server run`
- [ ] `server provision`: stream `JOBS` (`jobs.submit.>`, WorkQueue, File, DiscardNew), `TASK_EVENTS`, `JOBS_DLQ` с параметрами из раздела 6 plan.md
- [ ] Pull consumer для каждой очереди (`WORKERS_<QUEUE>`): Explicit Ack, `ack_wait` 60s, `max_deliver` 5, расчёт `max_ack_pending`/`max_waiting` от суммарной конкурентности
- [ ] Consumer `SERVER_EVENT_PROJECTOR` для `TASK_EVENTS`
- [ ] Параметр `NATS_REPLICAS`: 1 локально, 3 в production
- [ ] Подписка на advisory `max_deliver` как источник событий для DLQ Manager

Проверка: provision на локальном Docker Compose; `nats stream ls` / `nats consumer info` показывают корректные ресурсы.

## Этап 4. Сервер

- [ ] Axum HTTP API: `POST /v1/tasks` (валидация, UUIDv7, транзакция `tasks` + `outbox`, `202`, идемпотентность по `Idempotency-Key`)
- [ ] `GET /v1/tasks/{task_id}`: статус, попытки, результат, последняя ошибка
- [ ] `POST /v1/tasks/{task_id}/cancel`: `409` для терминальных задач, публикация в `tasks.cancel`, `202`
- [ ] `GET /v1/workers`, `GET /v1/workers/{worker_id}`: `online`/`offline` по heartbeat (15s)
- [ ] `GET /health/live`, `GET /health/ready` (PostgreSQL + NATS), `GET /metrics`
- [ ] Outbox Publisher: `FOR UPDATE SKIP LOCKED`, ожидание JetStream `PubAck`, retry с экспоненциальной задержкой и jitter, повторная публикация с тем же `Nats-Msg-Id`
- [ ] Event Projector: идемпотентность по `event_id`, транзакционное обновление `tasks` + запись события, `Ack` после commit, `Nak` при временной ошибке, `Term` при невалидном событии
- [ ] Отправка событий выполнения задач в сервер Centrifugo
- [ ] Машина состояний задачи: терминальные статусы не перезаписываются запоздалыми событиями
- [ ] Heartbeat Monitor: подписка `workers.heartbeat.*` (без queue group), in-memory карта воркеров, историю в PostgreSQL не сохранять
- [ ] Метрики из раздела 15 plan.md
- [ ] `POST /v1/workers/update`: обновление всех воркеров на указанную версию (опциональные фильтры `queue`, `language`); публикация команды broadcast в `workers.update` через Core NATS (best-effort, как отмена, не сохраняется в JetStream), `202`
- [ ] `POST /v1/workers/{worker_id}/update`: обновление одного воркера на указанную версию; публикация в `workers.update.<worker_id>`, `404` для неизвестного воркера, `202`
- [ ] Учёт `version` из heartbeat в карте воркеров: `GET /v1/workers` показывает текущую версию каждого воркера и прогресс rollout (сколько воркеров уже на целевой версии)

Проверка: интеграционные тесты 1–6, 17, 18 из раздела 16 plan.md.

## Этап 5. Rust Worker SDK

- [ ] Публичный API `Worker::new(WorkerConfig { ... }).handler(...).run()` (раздел 10 plan.md), валидация конфигурации
- [ ] Воркер может получать задачи из разных очередей; конкурентность задаётся отдельно для каждой очереди
- [ ] Pull-цикл: захват `Semaphore` до получения задачи, batch 1 для долгих blocking-задач
- [ ] Runtime: 1–2 async thread, `max_blocking_threads = concurrency`, обработчики только через `spawn_blocking`
- [ ] Трейт `TaskHandler`, `TaskContext` (`CancellationToken`, `task_id`, `attempt`, `trace_id`, `is_cancelled()`)
- [ ] `TaskError`: `Cancelled` / `Temporary` / `Permanent`, перехват panic через `JoinError` → `Temporary`
- [ ] Маппинг результатов: `Ok` → `task.succeeded` + `Ack`; `Temporary`/`Cancelled`/panic → `task.retrying` + `Nak(delay)`; `Permanent` → `task.failed` + DLQ + `Term`
- [ ] `Progress` каждые 20 секунд, независимо от блокирующего обработчика
- [ ] Cancellation registry с `execution_id`, подписка на `tasks.cancel`, событие `task.cancel_signal_received`
- [ ] При отмене не делать немедленный `Nak`: дождаться выхода обработчика, продолжая `Progress`
- [ ] Heartbeat: сразу при старте, далее каждые 5 секунд с jitter
- [ ] Публикация событий в `tasks.events.<task_id>` с `Nats-Msg-Id: <event_id>`
- [ ] Graceful shutdown по `SIGTERM`/`SIGINT` (раздел 13 plan.md)
- [ ] Поле `version` в heartbeat (версия бинарника из сборки или `WORKER_VERSION`)
- [ ] Подписка на `workers.update` и `workers.update.<worker_id>`: приём команды обновления, проверка фильтров queue/language, пропуск, если версия уже целевая, graceful shutdown под обновление (замена бинарника — Этап 8)
- [ ] Пример `examples/rust-worker`

Проверка: интеграционные тесты 3, 10, 11, 12, 14, 16 из раздела 16 plan.md.

## Этап 6. Go Worker SDK

- [ ] Публичный API с паритетом Rust SDK: `taskworker.New(Config{...})`, `worker.Handle(...)`
- [ ] Паритет с Rust SDK по работе с несколькими очередями и настройке конкурентности для каждой очереди
- [ ] Ошибки `Temporary` / `Permanent` / `Cancelled`
- [ ] Семафор на buffered channel, захват до получения задачи
- [ ] `context.WithCancel` на каждую задачу, перехват panic через `recover`
- [ ] Поведение `Ack`/`Nak`/`Term`/`Progress` полностью идентично Rust SDK
- [ ] Heartbeat и `Progress`, не зависящие от блокирующего обработчика
- [ ] Graceful shutdown через `context.Context` и `os.Signal`
- [ ] Паритет с Rust SDK по обновлениям: поле `version` в heartbeat, приём команд `workers.update` / `workers.update.<worker_id>`
- [ ] Пример `examples/go-worker`

Проверка: interoperability-тесты, интеграционные тесты 4, 13, 15 из раздела 16 plan.md.

## Этап 7. Надёжность

- [ ] Retry с задержкой и backoff
- [ ] DLQ Manager: постоянные ошибки, исчерпание `max_deliver`, невалидные задачи, задачи без обработчика; сохранение в `JOBS_DLQ` до `Term`
- [ ] Идемпотентность API и Event Projector
- [ ] Reconnect и backoff для NATS-клиентов
- [ ] Reliability-тесты (раздел 16 plan.md): убийство воркера до `Ack` / после side effect / после публикации результата, перезапуск сервера с непустым outbox, перезапуск NATS-ноды, разрыв соединения воркера, завершение 10% воркеров, гонка отмены с успешным завершением
- [ ] Тесты обновления воркеров: обновление одного воркера, массовое обновление с фильтром queue/language, offline-воркер пропускает команду (best-effort), повторная команда с той же версией не вызывает лишний перезапуск

Проверка: все reliability-тесты зелёные; критерий — отсутствие потерянных принятых задач (повторная доставка допускается).

## Этап 8. Эксплуатация

- [ ] Systemd unit для LXC (`deploy/systemd/`)
- [ ] Примеры переменных окружения
- [ ] NATS TLS и permissions (раздел 15 plan.md): роли сервера, воркера, provision с отдельными учётными данными
- [ ] Механизм самообновления воркера в LXC: скачивание артефакта по `artifact_url`, проверка `sha256`, замена бинарника, перезапуск через systemd
- [ ] Runbook: добавление очереди, воркера, нового `kind`; rolling update флота через API обновления
- [ ] Нагрузочные тесты на staging: 2000 LXC-воркеров, 2000 NATS-подключений, ~400 heartbeat/с, массовый reconnect с jitter, большой backlog, контроль `max_ack_pending`/`max_waiting`, heartbeat при занятых blocking-пулах
- [ ] Dashboard по метрикам
- [ ] Документация: пример создания нового воркера на Rust и на Go

## Definition of Done

Соответствие разделу 18 plan.md:

- [ ] Сервер принимает задачу и возвращает `202`; принятая задача не теряется при перезапуске сервера
- [ ] Rust- и Go-воркеры обрабатывают несколько очередей; новый воркер-проект не требует изменений сервера
- [ ] Конкурентность настраивается отдельно для каждой очереди каждого LXC-воркера
- [ ] Блокирующая задача не мешает NATS, heartbeat и отмене; долгая задача не перераспределяется, пока идёт `Progress`
- [ ] Падение воркера приводит к повторной доставке
- [ ] Отмена соответствует best-effort модели Asynq
- [ ] Результат доступен через HTTP API; постоянно невыполняемые задачи попадают в DLQ
- [ ] События выполнения задач отправляются в сервер Centrifugo
- [ ] Повторные события не портят состояние PostgreSQL
- [ ] Все integration, interoperability и reliability-тесты проходят
- [ ] API обновляет всех воркеров и одного воркера на указанную версию; прогресс rollout виден через `GET /v1/workers`
- [ ] Staging-тест подтверждает работу с 2000 LXC-воркерами
- [ ] Документация содержит пример создания нового воркера на Rust и Go
