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
- [x] Go-структуры протокола
- [x] Protobuf `TaskService` и `WorkerService` в `crates/contracts/proto/taskcluster/v1/`: enqueue/get/list/cancel, `Watch` с `resume_after_event_id`, worker management
- [x] Сгенерированные Rust/Go gRPC-типы и клиенты из одного Protobuf-источника; compatibility-тесты полей и status codes
- [x] Cross-language golden tests: Rust↔Go сериализация, общие golden JSON files
- [x] Тест совместимости: неизвестные необязательные поля не ломают старые версии
- [x] Контракт обновления воркеров: `worker-update-v1.schema.json` (`version`, `artifact_url`, `sha256`, фильтры `queue`/`language`), поле `version` в схеме heartbeat, endpoint'ы обновления в OpenAPI

Проверка: контрактные тесты из раздела 16 plan.md зелёные.

## Этап 3. Provision и PostgreSQL

- [x] Миграции: `0001_create_tasks.sql`, `0002_create_outbox.sql`, `0003_create_task_events.sql`, `0004_add_instance_id_to_task_events.sql` (схемы из раздела 7 plan.md)
- [x] Команды сервера: `server provision` и `server run`
- [x] `server provision`: stream `JOBS` (`jobs.submit.>`, WorkQueue, File, DiscardNew), `TASK_EVENTS`, `JOBS_DLQ` с параметрами из раздела 6 plan.md
- [x] Pull consumer для каждой очереди (`WORKERS_<QUEUE>`): Explicit Ack, `ack_wait` 60s, `max_deliver` 5, расчёт `max_ack_pending`/`max_waiting` от суммарной конкурентности
- [x] Consumer `SERVER_EVENT_PROJECTOR` для `TASK_EVENTS`
- [x] Параметр `NATS_REPLICAS`: 1 локально, 3 в production
- [x] Подписка на advisory `max_deliver` как источник событий для DLQ Manager

Проверка: provision на локальном Docker Compose; `nats stream ls` / `nats consumer info` показывают корректные ресурсы.

## Этап 4. Сервер

- [x] Axum HTTP API: `POST /v1/tasks` (валидация, UUIDv7, транзакция `tasks` + `outbox`, `202`, идемпотентность по `Idempotency-Key`)
- [x] `GET /v1/tasks/{task_id}`: статус, попытки, результат, последняя ошибка
- [x] `GET /v1/tasks`: фильтры queue/status/kind и cursor pagination для внешних клиентов
- [x] gRPC `TaskService` и `WorkerService` на общих application services: enqueue/get/list/cancel, `Watch` с resume по `event_id`, worker management, `SERVER_GRPC_ADDR`
- [x] gRPC auth metadata, TLS, typed status codes, deadlines, keepalive, connection reuse, bounded streams и flow control
- [x] `POST /v1/tasks/{task_id}/cancel`: `409` для терминальных задач, публикация в `tasks.cancel`, `202`
- [x] `GET /v1/workers`, `GET /v1/workers/{worker_id}`: `online`/`offline` по heartbeat (15s)
- [x] `GET /health/live`, `GET /health/ready` (PostgreSQL + NATS), `GET /metrics`
- [x] Outbox Publisher: `FOR UPDATE SKIP LOCKED`, ожидание JetStream `PubAck`, retry с экспоненциальной задержкой и jitter, повторная публикация с тем же `Nats-Msg-Id`
- [x] Event Projector: идемпотентность по `event_id`, транзакционное обновление `tasks` + запись события, `Ack` после commit, `Nak` при временной ошибке, `Term` при невалидном событии
- [x] Отправка событий выполнения задач в сервер Centrifugo через официальный `centrifuge-client`
- [x] Машина состояний задачи: терминальные статусы не перезаписываются запоздалыми событиями
- [x] Heartbeat Monitor: подписка `workers.heartbeat.*` (без queue group), in-memory карта воркеров, историю в PostgreSQL не сохранять
- [x] Метрики из раздела 15 plan.md
- [x] `POST /v1/workers/update`: обновление всех воркеров на указанную версию (опциональные фильтры `queue`, `language`); публикация команды broadcast в `workers.update` через Core NATS (best-effort, как отмена, не сохраняется в JetStream), `202`
- [x] `POST /v1/workers/{worker_id}/update`: обновление одного воркера на указанную версию; публикация в `workers.update.<worker_id>`, `404` для неизвестного воркера, `202`
- [x] Учёт `version` из heartbeat в карте воркеров: `GET /v1/workers` показывает текущую версию каждого воркера и прогресс rollout (сколько воркеров уже на целевой версии)

Проверка: интеграционные тесты 1–6, 17, 18, 37–40 из раздела 16 plan.md.

## Этап 5. Rust SDK

- [x] `TaskClient` для enqueue/wait и `TaskInspector` для get/list/cancel через gRPC: auth metadata, idempotency key, typed errors, безопасный retry, `Watch` вместо polling
- [x] Публичный API `Worker::new(WorkerConfig { ... }).handler(...).run()` (раздел 10 plan.md), валидация конфигурации
- [x] Воркер может получать задачи из разных очередей; конкурентность задаётся отдельно для каждой очереди
- [x] Pull-цикл: захват `Semaphore` до получения задачи, batch 1 для долгих blocking-задач
- [x] Runtime: 1–2 async thread, `max_blocking_threads = concurrency`, обработчики только через `spawn_blocking`
- [x] Трейт `TaskHandler`, `TaskContext` (`CancellationToken`, `task_id`, `attempt`, `trace_id`, `is_cancelled()`)
- [x] `TaskError`: `Cancelled` / `Temporary` / `Permanent`, перехват panic через `JoinError` → `Temporary`
- [x] Маппинг результатов: `Ok` → `task.succeeded` + `Ack`; `Temporary`/`Cancelled`/panic → `task.retrying` + `Nak(delay)`; `Permanent` → `task.failed` + DLQ + `Term`
- [x] `Progress` каждые 20 секунд, независимо от блокирующего обработчика
- [x] Cancellation registry с `execution_id`, подписка на `tasks.cancel`, событие `task.cancel_signal_received`
- [x] При отмене не делать немедленный `Nak`: дождаться выхода обработчика, продолжая `Progress`
- [x] Heartbeat: сразу при старте, далее каждые 5 секунд с jitter
- [x] Публикация событий в `tasks.events.<task_id>` с `Nats-Msg-Id: <event_id>`
- [x] Graceful shutdown по `SIGTERM`/`SIGINT` (раздел 13 plan.md)
- [x] Поле `version` в heartbeat (версия бинарника из сборки или `WORKER_VERSION`)
- [x] Подписка на `workers.update` и `workers.update.<worker_id>`: приём команды обновления, проверка фильтров queue/language, пропуск, если версия уже целевая, graceful shutdown под обновление (замена бинарника — Этап 8)
- [x] Пример `examples/rust-worker`: приложение создаёт producer и воркера с собственным `kind`

Проверка: интеграционные тесты 3, 10, 11, 12, 14, 16, 35 из раздела 16 plan.md.

## Этап 6. Go SDK

- [ ] Публичный API с паритетом Rust SDK: `taskworker.NewClient`, `TaskInspector`, `taskworker.New(Config{...})`, `worker.Handle(...)`, gRPC enqueue/wait/get/list/cancel и `Watch` с reconnect
- [ ] Паритет с Rust SDK по работе с несколькими очередями и настройке конкурентности для каждой очереди
- [ ] Ошибки `Temporary` / `Permanent` / `Cancelled`
- [ ] Семафор на buffered channel, захват до получения задачи
- [ ] `context.WithCancel` на каждую задачу, перехват panic через `recover`
- [ ] Поведение `Ack`/`Nak`/`Term`/`Progress` полностью идентично Rust SDK
- [ ] Heartbeat и `Progress`, не зависящие от блокирующего обработчика
- [ ] Graceful shutdown через `context.Context` и `os.Signal`
- [ ] Паритет с Rust SDK по обновлениям: поле `version` в heartbeat, приём команд `workers.update` / `workers.update.<worker_id>`
- [ ] Пример `examples/go-worker`: приложение создаёт producer и воркера с собственным `kind`, включая cross-language сценарий с Rust SDK

Проверка: interoperability-тесты, интеграционные тесты 4, 13, 15, 33, 34, 35 из раздела 16 plan.md.

## Этап 7. Надёжность

- [x] Retry с задержкой и backoff
- [x] DLQ Manager: постоянные ошибки, исчерпание `max_deliver`, невалидные задачи, задачи без обработчика; сохранение в `JOBS_DLQ` до `Term`
- [x] Идемпотентность API и Event Projector
- [x] Reconnect и backoff для NATS-клиентов
- [x] Manual requeue из DLQ после устранения постоянной ошибки, с audit-событием и идемпотентной повторной публикацией
- [x] Reliability-тесты (раздел 16 plan.md): убийство воркера до `Ack` / после side effect / после публикации результата, перезапуск сервера с непустым outbox, перезапуск NATS-ноды, разрыв соединения воркера, завершение 10% воркеров, гонка отмены с успешным завершением
- [x] Тесты обновления воркеров: обновление одного воркера, массовое обновление с фильтром queue/language, offline-воркер пропускает команду (best-effort), повторная команда с той же версией не вызывает лишний перезапуск

Проверка: все reliability-тесты зелёные; критерий — отсутствие потерянных принятых задач (повторная доставка допускается).

## Этап 8. Эксплуатация

- [x] Systemd unit для LXC (`deploy/systemd/`): `Restart=always`, backoff, `TimeoutStopSec` с запасом относительно `WORKER_SHUTDOWN_TIMEOUT`
- [x] Эксплуатационный профиль одной очереди на процесс и шаблоны реплик на общую очередь; централизованное именование `type-group`/`type-env-group` и hostname-очередей
- [x] Примеры переменных окружения
- [x] NATS TLS и permissions (раздел 15 plan.md): роли сервера, воркера, provision с отдельными учётными данными
- [x] gRPC TLS, auth metadata, keepalive и ограничения сообщений/streams; метрики requests, latency, active streams и events
- [x] Механизм самообновления воркера в LXC: скачивание артефакта по `artifact_url`, проверка `sha256`, атомарная замена бинарника, перезапуск через systemd, подтверждение запуска heartbeat и откат при неуспешной проверке
- [x] Runbook: добавление очереди, воркера, нового `kind`; rolling update флота через API обновления
- [ ] Нагрузочные тесты на staging: 2000 LXC-воркеров, 2000 NATS-подключений, ~400 heartbeat/с, массовый reconnect с jitter, большой backlog, контроль `max_ack_pending`/`max_waiting`, heartbeat при занятых blocking-пулах (сценарий `tests/load/staging.py` готов, требуется staging)
- [x] gRPC benchmark: throughput и p95/p99 enqueue/get относительно REST baseline, переиспользование каналов, массовые `Watch`-streams и reconnect без роста памяти
- [x] Dashboard по метрикам
- [x] Документация: пример создания нового воркера на Rust и на Go

## Этап 9. Совместимость со сценариями console-server и tqs

- [x] Проанализировать внутренние Asynq-воркеры `console-server` и реализацию `tqs`: очереди, concurrency, scheduler, групповые команды, sync/async вызовы, upload, live-логи, list/search, delete, worker discovery, self-update и systemd-запуск
- [ ] Создать reference-интеграции `console-server` и `tqs`: `TaskClient`/`TaskInspector` через gRPC API и собственные воркеры через Rust и Go SDK по модели Asynq, без изменений сервера для новых доменных `kind`
- [ ] Проверить Rust producer → Go worker и Go producer → Rust worker, включая idempotency, `Wait`, статусы и результаты
- [ ] Добавить версионированные payload-схемы `shell.command`, `shell.script`, доставки файлов с `artifact_url + sha256`, live-лога и результата с `stdout`, `stderr`, `exit_code`, `started_at`, `finished_at`
- [ ] Для клиентов без миграции на SDK реализовать отдельный TQS-совместимый HTTP-адаптер и его OpenAPI: async/sync bash, bash-script, multipart upload, task info, list/status/search, delete, `GET /api/v2/server/{name}`, update одного/всех воркеров
- [ ] Расширить paginated `GET /v1/tasks` legacy-фильтром `commandContains` через безопасное поисковое представление команды; legacy delete реализовать через cancel и tombstone без удаления audit-истории
- [ ] Добавить обработчики команд с env allowlist, `cwd`, execution timeout и завершением процессной группы; временные скрипты удаляются всегда, sync wait timeout не отменяет задачу без явного cancel
- [ ] Реализовать live stdout/stderr с `task_id`, `selfUID`, sequence number и bounded buffer; результат ограничен/truncated и не зависит от доступности Centrifugo
- [ ] Поддержать основную и `<queue>-environment` очереди с независимыми consumer/concurrency
- [ ] Добавить `artifact_sha256` в heartbeat, rollout до подтверждённых version/checksum с retry после reconnect, валидируемые изменения concurrency/NATS_URL из legacy update и пересчёт consumer limits по новой capacity
- [ ] Реализовать fan-out групповых команд по hostname-очередям с идемпотентным ключом `<parent_task_id>:<hostname>` и статусами success/partial/error
- [ ] Добавить отдельный scheduler с явной timezone и leader election или эквивалентной защитой от дублей
- [ ] Сохранить mapping `app_uid ↔ task_id` на стороне `console-server`; проверить Centrifugo-каналы, legacy-статусы и retention 8 часов как видимость адаптера без удаления истории ядра
- [ ] Написать migration guide по очередям `db/k8s/slim/pull/command/autotest`, hostname/environment-очередям, QAR artifacts и переходу с `MaxRetry(0)` на retry/DLQ
- [ ] Добавить compatibility-тесты legacy JSON и интеграционные тесты 19–36 из раздела 16 plan.md

Проверка: `console-server` и `tqs` создают воркеров и ставят задачи через оба SDK; legacy-вызовы работают через адаптер без изменения асинхронного ядра; list/delete/update совместимы, live-логи не блокируют результат, групповые и scheduled задачи не дублируются, rollout завершается после reconnect.

## Definition of Done

Соответствие разделу 18 plan.md:

- [ ] Сервер принимает задачу и возвращает `202`; принятая задача не теряется при перезапуске сервера
- [ ] Rust- и Go-воркеры обрабатывают несколько очередей; новый воркер-проект не требует изменений сервера
- [ ] Конкурентность настраивается отдельно для каждой очереди каждого LXC-воркера
- [ ] Блокирующая задача не мешает NATS, heartbeat и отмене; долгая задача не перераспределяется, пока идёт `Progress`
- [ ] Падение воркера приводит к повторной доставке
- [ ] Отмена соответствует best-effort модели Asynq
- [ ] Результат доступен через REST и gRPC API; постоянно невыполняемые задачи попадают в DLQ
- [ ] События выполнения задач отправляются в сервер Centrifugo
- [ ] Повторные события не портят состояние PostgreSQL
- [ ] `console-server` и `tqs` создают собственных воркеров через Rust и Go SDK, а producer/inspector работают через gRPC API по модели Asynq
- [ ] Все integration, interoperability и reliability-тесты проходят
- [ ] TQS-адаптер поддерживает async/sync команды, upload, list/search, delete и worker API; групповые задачи, rollout и scheduler проходят тесты 19–36
- [ ] API обновляет всех воркеров и одного воркера на указанную версию; прогресс rollout виден через `GET /v1/workers`
- [ ] Staging-тест подтверждает работу с 2000 LXC-воркерами
- [x] Документация содержит пример создания нового воркера на Rust и Go
