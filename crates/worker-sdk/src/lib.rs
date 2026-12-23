mod cancellation;
pub mod client;
pub mod config;
mod events;
mod executor;
mod handler;
mod heartbeat;
mod worker;

use std::error::Error;

pub use client::{
    CancelTaskResponse, ClientConfig, ClientError, ListTasksRequest, ListTasksResponse,
    TaskAccepted, TaskClient, TaskInspector, TaskState, TaskStatus, TaskSubmission, WaitOptions,
};
pub use config::{QueueConfig, WorkerConfig};
pub use contracts::protocol;
pub use handler::{Task, TaskContext, TaskError, TaskHandler};
pub use tokio_util::sync::CancellationToken;
pub use worker::Worker;

pub type AnyError = Box<dyn Error + Send + Sync>;
