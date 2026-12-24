use crate::db::{events, tasks as task_db};
use crate::domain::{TaskFilter, TaskState, TaskStatus as DomainTaskStatus, TaskSubmission};
use crate::grpc::{measure, status};
use crate::services::tasks;
use crate::state::AppState;
use contracts::task_cluster::v1::task_service_server::TaskService;
use contracts::task_cluster::v1::{
    CancelTaskRequest, CancelTaskResponse, EnqueueRequest, GetTaskRequest, ListTasksRequest,
    ListTasksResponse, TaskAccepted, TaskStatus, WatchResponse, WatchTaskRequest, watch_response,
};
use std::time::Duration;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status};
use uuid::Uuid;

/// gRPC-реализация сервиса задач (`taskcluster.v1.TaskService`).
pub struct TaskGrpc {
    /// Общее состояние приложения для вызова application services.
    pub state: AppState,
}

#[tonic::async_trait]
impl TaskService for TaskGrpc {
    /// Ставит задачу в очередь. `payload_json` обязан быть валидным JSON;
    /// пустой `idempotency_key` трактуется как его отсутствие.
    async fn enqueue(
        &self,
        request: Request<EnqueueRequest>,
    ) -> Result<Response<TaskAccepted>, Status> {
        measure(&self.state, "Enqueue", async {
            let request = request.into_inner();
            let payload = serde_json::from_slice(&request.payload_json)
                .map_err(|_| Status::invalid_argument("payload_json must contain valid JSON"))?;
            let accepted = tasks::enqueue(
                &self.state,
                TaskSubmission {
                    queue: request.queue,
                    kind: request.kind,
                    payload,
                    idempotency_key: (!request.idempotency_key.is_empty())
                        .then_some(request.idempotency_key),
                },
            )
            .await
            .map_err(status)?;
            Ok(Response::new(TaskAccepted {
                task_id: accepted.task_id,
                status: accepted.status.to_grpc() as i32,
            }))
        })
        .await
    }

    /// Возвращает текущий статус задачи по идентификатору.
    async fn get(&self, request: Request<GetTaskRequest>) -> Result<Response<TaskStatus>, Status> {
        measure(&self.state, "Get", async {
            let task = tasks::get(&self.state, &request.into_inner().task_id)
                .await
                .map_err(status)?;
            Ok(Response::new(domain_status(task)))
        })
        .await
    }

    /// Возвращает страницу задач с фильтрацией и курсорной пагинацией.
    async fn list(
        &self,
        request: Request<ListTasksRequest>,
    ) -> Result<Response<ListTasksResponse>, Status> {
        measure(&self.state, "List", async {
            let request = request.into_inner();
            let task_state = request
                .status
                .map(TaskState::from_grpc)
                .transpose()
                .map_err(status)?;
            let page = tasks::list(
                &self.state,
                TaskFilter {
                    queue: (!request.queue.is_empty()).then_some(request.queue),
                    status: task_state,
                    kind: (!request.kind.is_empty()).then_some(request.kind),
                    cursor: (!request.cursor.is_empty()).then_some(request.cursor),
                    limit: request.limit.clamp(1, 100),
                },
            )
            .await
            .map_err(status)?;
            Ok(Response::new(ListTasksResponse {
                tasks: page.tasks.into_iter().map(domain_status).collect(),
                next_cursor: page.next_cursor,
            }))
        })
        .await
    }

    /// Запрашивает отмену задачи и возвращает её текущий статус.
    async fn cancel(
        &self,
        request: Request<CancelTaskRequest>,
    ) -> Result<Response<CancelTaskResponse>, Status> {
        measure(&self.state, "Cancel", async {
            let accepted = tasks::cancel(&self.state, &request.into_inner().task_id)
                .await
                .map_err(status)?;
            Ok(Response::new(CancelTaskResponse {
                task_id: accepted.task_id,
                accepted: true,
                current_status: accepted.status.to_grpc() as i32,
            }))
        })
        .await
    }

    type WatchStream = ReceiverStream<Result<WatchResponse, Status>>;

    /// Серверный стрим: сначала отдаёт текущий статус задачи, затем
    /// поллит аудит-лог и шлёт новые события до терминального статуса.
    /// Поддерживает возобновление через `resume_after_event_id`.
    async fn watch(
        &self,
        request: Request<WatchTaskRequest>,
    ) -> Result<Response<Self::WatchStream>, Status> {
        measure(&self.state, "Watch", async {
            let request = request.into_inner();
            let task_id = tasks::parse_task_id(&request.task_id).map_err(status)?;
            let resume_after_event_id = request
                .resume_after_event_id
                .map(|value| {
                    Uuid::parse_str(&value)
                        .map_err(|_| Status::invalid_argument("invalid resume_after_event_id"))
                })
                .transpose()?;
            let state = self.state.clone();
            let (sender, receiver) = mpsc::channel(16);
            let stream_sender = sender.clone();
            let stream_state = state.clone();
            let stream_timeout = state.config.grpc_stream_timeout.0;
            let stream_guard = state.metrics.open_grpc_stream();

            tokio::spawn(async move {
                let _stream_guard = stream_guard;
                let stream = async move {
                    let initial = match tasks::get(&stream_state, &task_id.to_string()).await {
                        Ok(task) => task,
                        Err(error) => {
                            let _ = stream_sender.send(Err(status(error))).await;
                            return;
                        }
                    };
                    if stream_sender
                        .send(Ok(WatchResponse {
                            message: Some(watch_response::Message::CurrentStatus(domain_status(
                                initial,
                            ))),
                        }))
                        .await
                        .is_err()
                    {
                        return;
                    }
                    stream_state.metrics.record_grpc_stream_event();

                    let mut last_event_id = resume_after_event_id;
                    loop {
                        match events::events_after(&stream_state.pool, task_id, last_event_id).await
                        {
                            Ok(batch) => {
                                let batch_len = batch.len();
                                for event in batch {
                                    last_event_id = Some(event.event_id);
                                    let response = WatchResponse {
                                        message: Some(watch_response::Message::Event(
                                            event.into_grpc(),
                                        )),
                                    };
                                    if stream_sender.send(Ok(response)).await.is_err() {
                                        return;
                                    }
                                    stream_state.metrics.record_grpc_stream_event();
                                }
                                let terminal = task_db::get_task(&stream_state.pool, task_id)
                                    .await
                                    .map(|task| task.status.is_terminal())
                                    .unwrap_or(false);
                                if terminal && batch_len < 100 {
                                    return;
                                }
                                if batch_len == 0 {
                                    tokio::select! {
                                        _ = stream_sender.closed() => return,
                                        _ = tokio::time::sleep(Duration::from_millis(200)) => {}
                                    }
                                }
                            }
                            Err(error) => {
                                let _ = stream_sender.send(Err(status(error))).await;
                                return;
                            }
                        }
                    }
                };
                if tokio::time::timeout(stream_timeout, stream).await.is_err() {
                    let _ = sender
                        .send(Err(Status::deadline_exceeded(
                            "watch stream lifetime exceeded; reconnect with resume_after_event_id",
                        )))
                        .await;
                }
            });

            Ok(Response::new(ReceiverStream::new(receiver)))
        })
        .await
    }
}

/// Конвертирует доменный статус задачи в gRPC-представление.
fn domain_status(task: DomainTaskStatus) -> TaskStatus {
    TaskStatus {
        task_id: task.task_id,
        queue: task.queue,
        kind: task.kind,
        status: task.status.to_grpc() as i32,
        attempts: task.attempts.max(0) as u32,
        worker_id: task.worker_id,
        result_json: task.result.map(|value| value.to_string()),
        last_error: task.last_error,
        created_at: task.created_at,
        started_at: task.started_at,
        finished_at: task.finished_at,
        updated_at: task.updated_at,
    }
}
