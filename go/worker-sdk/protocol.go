package taskworker

import "encoding/json"

const SchemaVersion uint32 = 1

type TaskEnvelope struct {
	SchemaVersion uint32          `json:"schema_version"`
	ID            string          `json:"id"`
	Queue         string          `json:"queue"`
	Kind          string          `json:"kind"`
	CreatedAt     string          `json:"created_at"`
	TraceID       string          `json:"trace_id"`
	Payload       json.RawMessage `json:"payload"`
}

type TaskEvent struct {
	SchemaVersion uint32          `json:"schema_version"`
	EventID       string          `json:"event_id"`
	TaskID        string          `json:"task_id"`
	EventType     TaskEventType   `json:"event_type"`
	WorkerID      string          `json:"worker_id"`
	InstanceID    string          `json:"instance_id"`
	Attempt       uint32          `json:"attempt"`
	OccurredAt    string          `json:"occurred_at"`
	Payload       json.RawMessage `json:"payload"`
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

type TaskResult struct {
	Result json.RawMessage `json:"result"`
}

type CancelRequest struct {
	SchemaVersion uint32 `json:"schema_version"`
	TaskID        string `json:"task_id"`
	RequestedAt   string `json:"requested_at"`
}

type WorkerHeartbeat struct {
	SchemaVersion uint32         `json:"schema_version"`
	WorkerID      string         `json:"worker_id"`
	InstanceID    string         `json:"instance_id"`
	Language      WorkerLanguage `json:"language"`
	Queue         string         `json:"queue"`
	Capacity      uint           `json:"capacity"`
	InFlight      uint           `json:"in_flight"`
	StartedAt     string         `json:"started_at"`
	Timestamp     string         `json:"timestamp"`
	Version       string         `json:"version"`
}

type WorkerLanguage string

const (
	WorkerLanguageRust WorkerLanguage = "rust"
	WorkerLanguageGo   WorkerLanguage = "go"
)

type WorkerUpdate struct {
	SchemaVersion uint32          `json:"schema_version"`
	Version       string          `json:"version"`
	ArtifactURL   string          `json:"artifact_url"`
	SHA256        string          `json:"sha256"`
	Queue         *string         `json:"queue,omitempty"`
	Language      *WorkerLanguage `json:"language,omitempty"`
}
