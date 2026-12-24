# Эксплуатация Task Cluster

## Стандартный профиль LXC

Один процесс обслуживает одну очередь. Реплики используют один durable consumer и масштабируют общую ёмкость. Имя systemd-инстанса — `<queue>:<replica>`, например `db-billing:1` и `db-billing:2`. `worker_id` формируется как `<hostname>-<queue>-<replica>`.

Имена очередей создаются только через `deploy/lxc/queue-name.sh`:

```sh
. deploy/lxc/queue-name.sh
taskcluster_queue db billing production   # db-billing
taskcluster_queue db billing staging      # db-staging-billing
taskcluster_hostname_queue lxc-app-001    # lxc-app-001
```

Для операций с общим состоянием начинайте с `concurrency = 1`. Повышение допустимо после проверки идемпотентности конкретного `kind`.

Примеры переменных: `deploy/server.env.example`, `deploy/provision.env.example`, `deploy/lxc/worker.env.example`, `deploy/lxc/update.env.example`. Файлы с реальными паролями и токенами должны быть доступны только соответствующему сервисному пользователю.

## NATS TLS и роли

1. Выпустите server certificate с SAN для всех NATS DNS-имён. Установите server certificate, key и CA по путям из `deploy/nats/nats.conf.example`.
2. Задайте `NATS_SERVER_USER/PASSWORD`, `NATS_PROVISION_USER/PASSWORD`, `NATS_WORKER_USER/PASSWORD`, `NATS_WORKER_ID` и `NATS_WORKER_CONSUMER` в окружении `nats-server`. Скопируйте блок worker для каждого отдельного набора учётных данных, ограничив его собственным heartbeat, update-subject и consumer.
3. Запустите NATS с этим конфигом и JetStream store на постоянном диске. Для изменения списка пользователей примените новый конфиг через supported reload/restart-процедуру кластера.
4. В клиентах используйте `tls://...`, отдельные `NATS_USER/PASSWORD` и `NATS_CA_CERT`. Роль provision нужна только команде `server provision`; runtime server и worker не получают её пароль.

Production worker использует `WORKER_CREATE_CONSUMER=false`. При этом он запрашивает только `STREAM.INFO`, `CONSUMER.INFO` и `CONSUMER.MSG.NEXT`; права создания/изменения stream и consumer отсутствуют. Значение `true` оставлено для локальной разработки без отдельного provision каждой тестовой очереди.

## Добавление очереди

1. Получите централизованное имя через `queue-name.sh`.
2. Рассчитайте суммарную ёмкость: `sum(replica concurrency)`. Например, 20 реплик с concurrency 2 дают 40.
3. Добавьте `<queue>:40` в `NATS_QUEUES` provision-окружения. Для каждой очереди provision создаёт или обновляет `WORKERS_<QUEUE>` с `ack_wait=60s`, `max_deliver=5` и `max_ack_pending=max_waiting=ceil(1.5 * capacity)`.
4. Выполните:

   ```sh
   set -a; . /etc/taskcluster/provision.env; set +a
   server provision
   nats consumer info JOBS WORKERS_DB-BILLING
   ```

5. Добавьте отдельные NATS credentials с правами только на этот consumer и разверните первую реплику.

Перед изменением количества реплик или concurrency повторно обновите `NATS_QUEUES` и выполните provision. Не уменьшайте лимиты ниже фактической суммарной ёмкости запущенных воркеров.

## Установка воркера и реплик

Соберите пользовательский worker и `taskcluster-worker-update` (`cargo build --release -p worker-sdk --bin taskcluster-worker-update`). Установите бинарники в `/opt/taskcluster/bin/`, units из `deploy/systemd/` в `/etc/systemd/system/`, затем:

```sh
useradd --system --no-create-home --shell /usr/sbin/nologin taskcluster
mkdir -p /etc/taskcluster-worker/db-billing:1 /opt/taskcluster/bin
mkdir -p /opt/taskcluster/instances/db-billing:1
cp target/release/rust-worker /opt/taskcluster/instances/db-billing:1/worker
# Заполните config.toml, worker.env и update.env по примерам.
systemctl daemon-reload
systemctl enable --now taskcluster-worker@db-billing:1.service
systemctl enable --now taskcluster-worker-update@db-billing:1.path
```

Для реплики создайте `/etc/taskcluster-worker/db-billing:2` и `/opt/taskcluster/instances/db-billing:2/worker`, затем запустите `db-billing:2`. Каждый инстанс имеет независимые update request и version file. Общий `worker.env` задаёт NATS и shutdown; `WORKER_QUEUE`, `WORKER_ID` и `WORKER_UPDATE_REQUEST_PATH` unit вычисляет из имени инстанса.

`Restart=always` и `RestartSec=5s` обеспечивают перезапуск с паузой. При `WORKER_SHUTDOWN_TIMEOUT=30s` используется `TimeoutStopSec=60s`. При изменении внутреннего timeout увеличьте `TimeoutStopSec` с запасом и выполните `systemctl daemon-reload`.

Проверка:

```sh
systemctl status taskcluster-worker@db-billing:1.service
journalctl -u taskcluster-worker@db-billing:1.service -n 100
curl -H "Authorization: Bearer $SERVER_API_TOKEN" \
  "$SERVER_HTTP_URL/v1/workers/$(hostname)-db-billing-1"
```

## Новый `kind` и воркер на Rust

Добавьте версионированную payload-схему в `crates/contracts/tasks/`. Новый доменный обработчик принадлежит приложению; изменять server или SDK не нужно.

```rust
use worker_sdk::{ClientConfig, Task, TaskClient, TaskContext, TaskError, Worker, WorkerConfig};

fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let config = WorkerConfig::load("/etc/taskcluster-worker/config.toml")?;
    let producer = TaskClient::new(ClientConfig {
        grpc_addr: std::env::var("SERVER_GRPC_ADDR")?,
        api_token: std::env::var("SERVER_API_TOKEN").unwrap_or_default(),
        tls_ca_cert: std::env::var("SERVER_GRPC_TLS_CA_CERT").unwrap_or_default(),
        tls_domain: std::env::var("SERVER_GRPC_TLS_DOMAIN").unwrap_or_default(),
        ..Default::default()
    })?;
    let _ = producer; // Producer можно вынести в отдельный процесс.

    Worker::new(config)
        .handler("billing.recalculate", |ctx: TaskContext, task: Task| {
            if ctx.is_cancelled() {
                return Err(TaskError::Cancelled);
            }
            let account_id = task.payload["account_id"]
                .as_str()
                .ok_or_else(|| TaskError::Permanent("account_id is required".into()))?;
            // Выполнить идемпотентную доменную операцию.
            Ok(serde_json::json!({"account_id": account_id, "recalculated": true}))
        })
        .run_with_runtime()
}
```

Handler выполняется в blocking pool. Долгая работа проверяет `ctx.is_cancelled()`; heartbeat и `Progress` продолжаются независимо.

## Новый `kind` и воркер на Go

Go API следует той же модели `TaskClient`/`TaskInspector`/`Worker`:

```go
package main

import (
    "context"
    "os/signal"
    "syscall"

    taskworker "github.com/dimazaicev88/task-cluster-rs/go/worker-sdk"
)

func main() error {
    ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
    defer stop()

    worker, err := taskworker.New(taskworker.Config{
        NATSURL: "tls://nats-1.example.net:4222",
        Stream: "JOBS",
        Consumer: "WORKERS_DB-BILLING",
        Queue: "db-billing",
        WorkerID: "lxc-go-001-db-billing-1",
        Concurrency: 1,
    })
    if err != nil {
        return err
    }
    worker.Handle("billing.recalculate", func(ctx context.Context, task taskworker.Task) (any, error) {
        select {
        case <-ctx.Done():
            return nil, taskworker.Cancelled()
        default:
        }
        return map[string]any{"recalculated": true}, nil
    })
    return worker.Run(ctx)
}
```

Producer и inspector используют `taskworker.NewClient`, `Enqueue`, `Wait`, `Get`, `List` и `Cancel`; для `Enqueue` задавайте стабильный `IdempotencyKey`. Реализация Go runtime относится к этапу 6; до её завершения этот пример является спецификацией публичного API.

## Rolling update через API

1. Соберите новый бинарник, разместите его на HTTPS artifact storage и вычислите SHA-256:

   ```sh
   sha256sum worker-1.2.0
   ```

2. Обновите один canary-инстанс:

   ```sh
   curl -X POST "$SERVER_HTTP_URL/v1/workers/lxc-001-db-billing-1/update" \
     -H "Authorization: Bearer $SERVER_API_TOKEN" \
     -H 'Content-Type: application/json' \
     -d '{"version":"1.2.0","artifact_url":"https://artifacts.example.net/worker-1.2.0","sha256":"<64-hex-sha256>"}'
   ```

3. SDK атомарно создаёт `update.json`. Path unit запускает helper, который скачивает файл, проверяет размер и SHA-256, останавливает worker, сохраняет старый бинарник hard link’ом и атомарно заменяет его через `rename`. После запуска helper ждёт online heartbeat с версией `1.2.0`. При ошибке запуска, timeout или несовпадении версии он восстанавливает предыдущий бинарник и `WORKER_VERSION`, затем запускает старую версию.
4. Проверьте canary, `GET /v1/workers/{worker_id}` и журналы update service. После успешной проверки запустите rollout по очереди и языку:

   ```sh
   curl -X POST "$SERVER_HTTP_URL/v1/workers/update" \
     -H "Authorization: Bearer $SERVER_API_TOKEN" -H 'Content-Type: application/json' \
     -d '{"version":"1.2.0","artifact_url":"https://artifacts.example.net/worker-1.2.0","sha256":"<64-hex-sha256>","queue":"db-billing","language":"rust"}'
   ```

5. Отслеживайте `rollout.updated/rollout.total` в `GET /v1/workers`. Команда best-effort: offline worker не получает сообщение, поэтому обновите его после возврата online. Повтор команды с версией, уже указанной в heartbeat, игнорируется.

## gRPC TLS и ограничения

Server получает `SERVER_GRPC_TLS_CERT/KEY`, общий `SERVER_API_TOKEN`, лимиты `SERVER_GRPC_MAX_DECODING_MESSAGE_SIZE`, `SERVER_GRPC_MAX_ENCODING_MESSAGE_SIZE`, `SERVER_GRPC_MAX_CONCURRENT_STREAMS` и `SERVER_GRPC_STREAM_TIMEOUT`. По истечении stream timeout клиент `Wait` переподключается с последним `resume_after_event_id`.

Rust client использует `https://` в `SERVER_GRPC_ADDR`. Системные CA включены; для внутреннего CA задайте `SERVER_GRPC_TLS_CA_CERT`, а при отличии SAN от адреса — `SERVER_GRPC_TLS_DOMAIN`. Канал и keepalive переиспользуются всеми вызовами клиента.

Prometheus scrape `/metrics`. Grafana dashboard находится в `deploy/grafana/dashboards/task-cluster.json`; provisioning — в `deploy/grafana/provisioning/`. Задайте `PROMETHEUS_URL` и смонтируйте dashboard в `/var/lib/grafana/dashboards`, provisioning — в `/etc/grafana/provisioning/`.

## Нагрузочная проверка

Benchmark переиспользует gRPC channel и HTTP pool, измеряет enqueue/get throughput и p50/p95/p99, затем создаёт массовые `Watch` streams в несколько волн и проверяет `grpc_active_streams=0` и рост RSS сервера:

```sh
SERVER_GRPC_ADDR=http://127.0.0.1:50051 \
SERVER_HTTP_URL=http://127.0.0.1:8080 \
BENCH_REQUESTS=10000 BENCH_CONCURRENCY=100 \
BENCH_WATCHERS=1000 BENCH_WATCH_WAVES=3 \
cargo run --release -p taskcluster-load --bin grpc_benchmark
```

Staging-сценарий требует 2000 реальных LXC, SSH-доступ, настроенные systemd units, NATS CLI на `--nats-host` и inventory по образцу `tests/load/inventory.example`:

```sh
python3 tests/load/staging.py start --inventory workers.txt --nats-host nats-admin
python3 tests/load/staging.py verify --inventory workers.txt --nats-host nats-admin
python3 tests/load/staging.py backlog --inventory workers.txt --nats-host nats-admin
python3 tests/load/staging.py busy --inventory workers.txt --nats-host nats-admin
python3 tests/load/staging.py reconnect --inventory workers.txt --nats-host nats-admin
python3 tests/load/staging.py verify --inventory workers.txt --nats-host nats-admin
```

`verify` проверяет online-число, частоту около `workers/5` heartbeat/s и consumer limits от суммарной ёмкости. `backlog` создаёт 100000 задач по умолчанию; `busy` сочетает blocking-задачи с проверкой heartbeat; `reconnect` перезапускает флот со случайным jitter до 5 секунд. Результаты benchmark сохраняются как JSON и сравниваются по gRPC/REST throughput и p95/p99.
