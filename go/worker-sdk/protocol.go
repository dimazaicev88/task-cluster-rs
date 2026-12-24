package taskworker

import "encoding/json"

const SchemaVersion uint32 = 1

// TaskEnvelope описывает задачу, передаваемую через JetStream.
type TaskEnvelope struct {
	// SchemaVersion задаёт версию схемы envelope.
	SchemaVersion uint32 `json:"schema_version"`
	// ID содержит уникальный идентификатор задачи.
	ID string `json:"id"`
	// Queue задаёт очередь назначения.
	Queue string `json:"queue"`
	// Kind определяет доменный обработчик.
	Kind string `json:"kind"`
	// CreatedAt содержит время создания в RFC 3339.
	CreatedAt string `json:"created_at"`
	// TraceID связывает задачу со сквозной трассировкой.
	TraceID string `json:"trace_id"`
	// Payload содержит версионированные входные данные задачи.
	Payload json.RawMessage `json:"payload"`
}

// TaskEvent описывает событие жизненного цикла задачи.
type TaskEvent struct {
	// SchemaVersion задаёт версию схемы события.
	SchemaVersion uint32 `json:"schema_version"`
	// EventID обеспечивает идемпотентность проекции события.
	EventID string `json:"event_id"`
	// TaskID идентифицирует связанную задачу.
	TaskID string `json:"task_id"`
	// EventType определяет переход или служебное событие.
	EventType TaskEventType `json:"event_type"`
	// WorkerID идентифицирует воркер, создавший событие.
	WorkerID string `json:"worker_id"`
	// InstanceID идентифицирует конкретный процесс воркера.
	InstanceID string `json:"instance_id"`
	// Attempt содержит номер попытки выполнения.
	Attempt uint32 `json:"attempt"`
	// OccurredAt содержит время возникновения в RFC 3339.
	OccurredAt string `json:"occurred_at"`
	// Payload содержит результат, ошибку или дополнительные сведения.
	Payload json.RawMessage `json:"payload"`
}

type TaskEventType string

const (
	TaskStarted              TaskEventType = "task.started"
	TaskProgress             TaskEventType = "task.progress"
	TaskRetrying             TaskEventType = "task.retrying"
	TaskSucceeded            TaskEventType = "task.succeeded"
	TaskFailed               TaskEventType = "task.failed"
	TaskCancelSignalReceived TaskEventType = "task.cancel_signal_received"
	TaskRequeued             TaskEventType = "task.requeued"
)

// TaskResult содержит результат успешного выполнения задачи.
type TaskResult struct {
	// Result содержит произвольные выходные данные обработчика.
	Result json.RawMessage `json:"result"`
}

// CancelRequest описывает best-effort запрос cooperative cancellation.
type CancelRequest struct {
	// SchemaVersion задаёт версию схемы запроса.
	SchemaVersion uint32 `json:"schema_version"`
	// TaskID идентифицирует отменяемую задачу.
	TaskID string `json:"task_id"`
	// RequestedAt содержит время запроса в RFC 3339.
	RequestedAt string `json:"requested_at"`
}

// WorkerHeartbeat содержит текущее состояние и ёмкость воркера.
type WorkerHeartbeat struct {
	// SchemaVersion задаёт версию схемы heartbeat.
	SchemaVersion uint32 `json:"schema_version"`
	// WorkerID содержит стабильный идентификатор воркера.
	WorkerID string `json:"worker_id"`
	// InstanceID идентифицирует текущий запущенный процесс.
	InstanceID string `json:"instance_id"`
	// Language указывает язык SDK.
	Language WorkerLanguage `json:"language"`
	// Queue задаёт обслуживаемую очередь.
	Queue string `json:"queue"`
	// Capacity содержит настроенную конкурентность.
	Capacity uint `json:"capacity"`
	// InFlight содержит число выполняемых задач.
	InFlight uint `json:"in_flight"`
	// StartedAt содержит время запуска процесса в RFC 3339.
	StartedAt string `json:"started_at"`
	// Timestamp содержит время отправки heartbeat в RFC 3339.
	Timestamp string `json:"timestamp"`
	// Version содержит версию бинарника воркера.
	Version string `json:"version"`
}

type WorkerLanguage string

const (
	WorkerLanguageRust WorkerLanguage = "rust"
	WorkerLanguageGo   WorkerLanguage = "go"
)

// WorkerUpdate описывает команду обновления воркера на новый артефакт.
type WorkerUpdate struct {
	// SchemaVersion задаёт версию схемы команды.
	SchemaVersion uint32 `json:"schema_version"`
	// Version содержит целевую версию бинарника.
	Version string `json:"version"`
	// ArtifactURL задаёт адрес скачивания артефакта.
	ArtifactURL string `json:"artifact_url"`
	// SHA256 содержит ожидаемую контрольную сумму артефакта.
	SHA256 string `json:"sha256"`
	// Queue ограничивает rollout указанной очередью.
	Queue *string `json:"queue,omitempty"`
	// Language ограничивает rollout указанным языком SDK.
	Language *WorkerLanguage `json:"language,omitempty"`
}
