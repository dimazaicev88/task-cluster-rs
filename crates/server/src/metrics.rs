use std::sync::atomic::{AtomicU64, Ordering};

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
    tasks_received_total: AtomicU64,
    tasks_published_total: AtomicU64,
    tasks_succeeded_total: AtomicU64,
    tasks_failed_total: AtomicU64,
    tasks_retried_total: AtomicU64,
    task_duration_seconds: AtomicU64,
    worker_heartbeat_total: AtomicU64,
    cancel_signals_sent_total: AtomicU64,
    cancel_signals_received_total: AtomicU64,
    nats_reconnects_total: AtomicU64,
    jetstream_redeliveries_total: AtomicU64,
    outbox_publish_errors_total: AtomicU64,
    dlq_events_total: AtomicU64,
}

impl Default for Metrics {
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
        output
    }
}
