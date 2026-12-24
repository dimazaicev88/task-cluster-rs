use std::collections::HashMap;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tonic::Code;

const GRPC_DURATION_BUCKETS: [f64; 12] = [
    0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
];

/// Метрики одного gRPC-метода.
#[derive(Default)]
struct GrpcMethodMetrics {
    /// Число запросов, сгруппированное по коду результата.
    requests: HashMap<String, u64>,

    /// Накопительные значения buckets гистограммы длительности.
    duration_buckets: Vec<u64>,

    /// Общее число измерений длительности.
    duration_count: u64,

    /// Суммарная длительность запросов в секундах.
    duration_sum: f64,
}

/// Метрики всех gRPC-методов.
#[derive(Default)]
struct GrpcMetrics {
    /// Метрики, индексированные именем RPC.
    methods: HashMap<String, GrpcMethodMetrics>,
}

/// Уменьшает gauge активных streams при завершении или отмене stream.
pub struct GrpcStreamGuard {
    /// Реестр, в котором хранится соответствующий gauge.
    metrics: Arc<Metrics>,
}

impl Drop for GrpcStreamGuard {
    /// Снимает регистрацию активного stream.
    fn drop(&mut self) {
        self.metrics
            .grpc_active_streams
            .fetch_sub(1, Ordering::Relaxed);
    }
}

/// Идентификатор счётчика метрик сервера.
#[derive(Clone, Copy)]
pub enum Metric {
    TasksReceived,
    TasksPublished,
    TasksSucceeded,
    TasksFailed,
    TasksRetried,
    TaskDurationSeconds,
    WorkerHeartbeat,
    CancelSignalsSent,
    CancelSignalsReceived,
    NatsReconnects,
    JetstreamRedeliveries,
    OutboxPublishErrors,
    DlqEvents,
}

/// Набор атомарных счётчиков метрик, экспортируемых в формате Prometheus.
pub struct Metrics {
    /// Число принятых API задач.
    tasks_received_total: AtomicU64,

    /// Число задач, опубликованных из outbox.
    tasks_published_total: AtomicU64,

    /// Число успешно завершённых задач.
    tasks_succeeded_total: AtomicU64,

    /// Число задач, завершённых ошибкой.
    tasks_failed_total: AtomicU64,

    /// Число повторных попыток задач.
    tasks_retried_total: AtomicU64,

    /// Суммарная длительность выполнения задач в секундах.
    task_duration_seconds: AtomicU64,

    /// Число принятых heartbeat.
    worker_heartbeat_total: AtomicU64,

    /// Число отправленных сигналов отмены.
    cancel_signals_sent_total: AtomicU64,

    /// Число подтверждённых воркерами сигналов отмены.
    cancel_signals_received_total: AtomicU64,

    /// Число подключений NATS после запуска или разрыва.
    nats_reconnects_total: AtomicU64,

    /// Число повторно доставленных событий JetStream.
    jetstream_redeliveries_total: AtomicU64,

    /// Число ошибок публикации outbox.
    outbox_publish_errors_total: AtomicU64,

    /// Число событий, связанных с DLQ и requeue.
    dlq_events_total: AtomicU64,

    /// Счётчики и гистограммы gRPC-методов.
    grpc: Mutex<GrpcMetrics>,

    /// Текущее число активных `Watch`-streams.
    grpc_active_streams: AtomicI64,

    /// Число сообщений, отправленных в `Watch`-streams.
    grpc_stream_events_total: AtomicU64,
}

impl Default for Metrics {
    /// Создаёт пустой реестр метрик.
    fn default() -> Self {
        Self::new()
    }
}

impl Metrics {
    /// Создаёт набор счётчиков с нулевыми значениями.
    pub fn new() -> Self {
        Self {
            tasks_received_total: AtomicU64::new(0),
            tasks_published_total: AtomicU64::new(0),
            tasks_succeeded_total: AtomicU64::new(0),
            tasks_failed_total: AtomicU64::new(0),
            tasks_retried_total: AtomicU64::new(0),
            task_duration_seconds: AtomicU64::new(0),
            worker_heartbeat_total: AtomicU64::new(0),
            cancel_signals_sent_total: AtomicU64::new(0),
            cancel_signals_received_total: AtomicU64::new(0),
            nats_reconnects_total: AtomicU64::new(0),
            jetstream_redeliveries_total: AtomicU64::new(0),
            outbox_publish_errors_total: AtomicU64::new(0),
            dlq_events_total: AtomicU64::new(0),
            grpc: Mutex::new(GrpcMetrics::default()),
            grpc_active_streams: AtomicI64::new(0),
            grpc_stream_events_total: AtomicU64::new(0),
        }
    }

    /// Увеличивает выбранный счётчик на единицу.
    pub fn increment(&self, metric: Metric) {
        let counter = match metric {
            Metric::TasksReceived => &self.tasks_received_total,
            Metric::TasksPublished => &self.tasks_published_total,
            Metric::TasksSucceeded => &self.tasks_succeeded_total,
            Metric::TasksFailed => &self.tasks_failed_total,
            Metric::TasksRetried => &self.tasks_retried_total,
            Metric::TaskDurationSeconds => &self.task_duration_seconds,
            Metric::WorkerHeartbeat => &self.worker_heartbeat_total,
            Metric::CancelSignalsSent => &self.cancel_signals_sent_total,
            Metric::CancelSignalsReceived => &self.cancel_signals_received_total,
            Metric::NatsReconnects => &self.nats_reconnects_total,
            Metric::JetstreamRedeliveries => &self.jetstream_redeliveries_total,
            Metric::OutboxPublishErrors => &self.outbox_publish_errors_total,
            Metric::DlqEvents => &self.dlq_events_total,
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    /// Добавляет секунды к суммарной длительности выполнения задач.
    pub fn add_duration(&self, seconds: u64) {
        self.task_duration_seconds
            .fetch_add(seconds, Ordering::Relaxed);
    }

    /// Регистрирует результат и длительность вызова указанного gRPC-метода.
    pub fn record_grpc_request(&self, method: &str, duration: Duration, code: Code) {
        let mut grpc = self.grpc.lock().unwrap_or_else(|error| error.into_inner());
        let method = grpc
            .methods
            .entry(method.to_string())
            .or_insert_with(|| GrpcMethodMetrics {
                duration_buckets: vec![0; GRPC_DURATION_BUCKETS.len()],
                ..Default::default()
            });
        *method.requests.entry(format!("{code:?}")).or_default() += 1;
        method.duration_count += 1;
        let seconds = duration.as_secs_f64();
        method.duration_sum += seconds;
        for (index, upper_bound) in GRPC_DURATION_BUCKETS.iter().enumerate() {
            if seconds <= *upper_bound {
                method.duration_buckets[index] += 1;
            }
        }
    }

    /// Увеличивает число активных streams и возвращает guard для его снятия.
    pub fn open_grpc_stream(self: &Arc<Self>) -> GrpcStreamGuard {
        self.grpc_active_streams.fetch_add(1, Ordering::Relaxed);
        GrpcStreamGuard {
            metrics: self.clone(),
        }
    }

    /// Учитывает одно сообщение, успешно переданное в `Watch`-stream.
    pub fn record_grpc_stream_event(&self) {
        self.grpc_stream_events_total
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Рендерит все счётчики и переданные gauge-значения
    /// в текстовом exposition-формате Prometheus.
    pub fn render(
        &self,
        outbox_pending: i64,
        event_lag: i64,
        in_flight: usize,
        capacity: usize,
    ) -> String {
        let mut output = String::new();
        for (name, value) in [
            (
                "tasks_received_total",
                self.tasks_received_total.load(Ordering::Relaxed),
            ),
            (
                "tasks_published_total",
                self.tasks_published_total.load(Ordering::Relaxed),
            ),
            (
                "tasks_succeeded_total",
                self.tasks_succeeded_total.load(Ordering::Relaxed),
            ),
            (
                "tasks_failed_total",
                self.tasks_failed_total.load(Ordering::Relaxed),
            ),
            (
                "tasks_retried_total",
                self.tasks_retried_total.load(Ordering::Relaxed),
            ),
            (
                "task_duration_seconds",
                self.task_duration_seconds.load(Ordering::Relaxed),
            ),
            (
                "worker_heartbeat_total",
                self.worker_heartbeat_total.load(Ordering::Relaxed),
            ),
            (
                "cancel_signals_sent_total",
                self.cancel_signals_sent_total.load(Ordering::Relaxed),
            ),
            (
                "cancel_signals_received_total",
                self.cancel_signals_received_total.load(Ordering::Relaxed),
            ),
            (
                "nats_reconnects_total",
                self.nats_reconnects_total.load(Ordering::Relaxed),
            ),
            (
                "jetstream_redeliveries_total",
                self.jetstream_redeliveries_total.load(Ordering::Relaxed),
            ),
            (
                "outbox_publish_errors_total",
                self.outbox_publish_errors_total.load(Ordering::Relaxed),
            ),
            (
                "dlq_events_total",
                self.dlq_events_total.load(Ordering::Relaxed),
            ),
        ] {
            output.push_str(&format!("# TYPE {name} counter\n{name} {value}\n"));
        }
        for (name, value) in [
            ("worker_in_flight", in_flight as i64),
            ("worker_concurrency", capacity as i64),
            ("outbox_pending", outbox_pending),
            ("event_projector_lag", event_lag),
        ] {
            output.push_str(&format!("# TYPE {name} gauge\n{name} {value}\n"));
        }

        output.push_str("# TYPE grpc_requests_total counter\n");
        output.push_str("# TYPE grpc_request_duration_seconds histogram\n");
        let grpc = self.grpc.lock().unwrap_or_else(|error| error.into_inner());
        let mut methods = grpc.methods.iter().collect::<Vec<_>>();
        methods.sort_by_key(|(method, _)| *method);
        for (method_name, method) in methods {
            let mut requests = method.requests.iter().collect::<Vec<_>>();
            requests.sort_by_key(|(code, _)| *code);
            for (code, value) in requests {
                output.push_str(&format!(
                    "grpc_requests_total{{method=\"{method_name}\",code=\"{code}\"}} {value}\n"
                ));
            }
            for (index, upper_bound) in GRPC_DURATION_BUCKETS.iter().enumerate() {
                output.push_str(&format!(
                    "grpc_request_duration_seconds_bucket{{method=\"{method_name}\",le=\"{upper_bound}\"}} {}\n",
                    method.duration_buckets[index]
                ));
            }
            output.push_str(&format!(
                "grpc_request_duration_seconds_bucket{{method=\"{method_name}\",le=\"+Inf\"}} {}\n",
                method.duration_count
            ));
            output.push_str(&format!(
                "grpc_request_duration_seconds_sum{{method=\"{method_name}\"}} {}\n",
                method.duration_sum
            ));
            output.push_str(&format!(
                "grpc_request_duration_seconds_count{{method=\"{method_name}\"}} {}\n",
                method.duration_count
            ));
        }
        drop(grpc);
        output.push_str(&format!(
            "# TYPE grpc_active_streams gauge\ngrpc_active_streams {}\n",
            self.grpc_active_streams.load(Ordering::Relaxed)
        ));
        output.push_str(&format!(
            "# TYPE grpc_stream_events_total counter\ngrpc_stream_events_total {}\n",
            self.grpc_stream_events_total.load(Ordering::Relaxed)
        ));
        if let Some(rss) = resident_memory_bytes() {
            output.push_str(&format!(
                "# TYPE process_resident_memory_bytes gauge\nprocess_resident_memory_bytes {rss}\n"
            ));
        }
        output
    }
}

/// Читает RSS текущего процесса из `/proc/self/status` на Linux.
#[cfg(target_os = "linux")]
fn resident_memory_bytes() -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    status.lines().find_map(|line| {
        let value = line.strip_prefix("VmRSS:")?.trim().strip_suffix("kB")?;
        value.trim().parse::<u64>().ok()?.checked_mul(1024)
    })
}

/// Возвращает отсутствие RSS-метрики на платформах без `/proc`.
#[cfg(not(target_os = "linux"))]
fn resident_memory_bytes() -> Option<u64> {
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    /// Проверяет экспорт gRPC counters, histogram и lifecycle active streams.
    fn exports_grpc_latency_and_stream_metrics() {
        let metrics = Arc::new(Metrics::new());
        metrics.record_grpc_request("Enqueue", Duration::from_millis(20), Code::Ok);
        metrics.record_grpc_request("Enqueue", Duration::from_secs(2), Code::Unavailable);
        {
            let _stream = metrics.open_grpc_stream();
            metrics.record_grpc_stream_event();
            let output = metrics.render(0, 0, 0, 0);
            assert!(output.contains("grpc_requests_total{method=\"Enqueue\",code=\"Ok\"} 1"));
            assert!(output.contains("grpc_active_streams 1"));
            assert!(output.contains("grpc_stream_events_total 1"));
            assert!(output.contains("grpc_request_duration_seconds_count{method=\"Enqueue\"} 2"));
        }
        assert!(metrics.render(0, 0, 0, 0).contains("grpc_active_streams 0"));
    }
}
