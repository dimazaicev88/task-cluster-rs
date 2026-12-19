use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const SCHEMA_VERSION: u32 = 1;
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TaskEnvelope {
    pub schema_version: u32,
    pub id: String,
    pub queue: String,
    pub kind: String,
    pub created_at: String,
    pub trace_id: String,
    pub payload: Value,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TaskEvent {
    pub schema_version: u32,
    pub event_id: String,
    pub task_id: String,
    pub event_type: TaskEventType,
    pub worker_id: String,
    pub instance_id: String,
    pub attempt: u32,
    pub occurred_at: String,
    pub payload: Value,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TaskEventType {
    #[serde(rename = "task.started")]
    Started,

    #[serde(rename = "task.progress")]
    Progress,

    #[serde(rename = "task.retrying")]
    Retrying,

    #[serde(rename = "task.succeeded")]
    Succeeded,

    #[serde(rename = "task.failed")]
    Failed,

    #[serde(rename = "task.cancel_signal_received")]
    CancelSignalReceived,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TaskResult {
    pub result: Value,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CancelRequest {
    pub schema_version: u32,
    pub task_id: String,
    pub requested_at: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WorkerHeartbeat {
    pub schema_version: u32,
    pub worker_id: String,
    pub instance_id: String,
    pub language: WorkerLanguage,
    pub queue: String,
    pub capacity: usize,
    pub in_flight: usize,
    pub started_at: String,
    pub timestamp: String,
    pub version: String,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum WorkerLanguage {
    Rust,
    Go,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WorkerUpdate {
    pub schema_version: u32,
    pub version: String,
    pub artifact_url: String,
    pub sha256: String,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub language: Option<WorkerLanguage>,
}
