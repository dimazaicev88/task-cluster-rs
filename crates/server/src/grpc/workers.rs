use crate::domain::{WorkerState, WorkerStatus, WorkerUpdateRequest};
use crate::grpc::{measure, status};
use crate::services::workers;
use crate::state::AppState;
use contracts::task_cluster::v1::worker_service_server::WorkerService;
use contracts::task_cluster::v1::{
    GetWorkerRequest, ListWorkersRequest, ListWorkersResponse, RolloutProgress,
    UpdateWorkersRequest, UpdateWorkersResponse, WorkerLanguage, WorkerStatus as GrpcWorkerStatus,
    WorkerUpdateResult,
};
use tonic::{Request, Response, Status};

/// gRPC-реализация сервиса воркеров (`taskcluster.v1.WorkerService`).
pub struct WorkerGrpc {
    /// Общее состояние приложения для вызова application services.
    pub state: AppState,
}

#[tonic::async_trait]
impl WorkerService for WorkerGrpc {
    /// Возвращает список воркеров с опциональным фильтром по очереди
    /// и прогресс текущего rollout'а обновлений.
    async fn list_workers(
        &self,
        request: Request<ListWorkersRequest>,
    ) -> Result<Response<ListWorkersResponse>, Status> {
        measure(&self.state, "ListWorkers", async {
            let request = request.into_inner();
            let list = workers::list(&self.state).await.map_err(status)?;
            let workers = list
                .workers
                .into_iter()
                .filter(|worker| request.queue.is_empty() || worker.queue == request.queue)
                .map(worker_status)
                .collect();
            Ok(Response::new(ListWorkersResponse {
                workers,
                rollout: list.rollout.map(|rollout| RolloutProgress {
                    target_version: rollout.target_version,
                    total: rollout.total,
                    updated: rollout.updated,
                }),
            }))
        })
        .await
    }

    /// Возвращает статус одного воркера.
    async fn get_worker(
        &self,
        request: Request<GetWorkerRequest>,
    ) -> Result<Response<GrpcWorkerStatus>, Status> {
        measure(&self.state, "GetWorker", async {
            let worker = workers::get(&self.state, &request.into_inner().worker_id)
                .await
                .map_err(status)?;
            Ok(Response::new(worker_status(worker)))
        })
        .await
    }

    /// Рассылает команду обновления воркерам (одному, если задан
    /// `worker_id`, либо всем подходящим по очереди и языку) и
    /// возвращает результат по каждому адресату.
    async fn update_workers(
        &self,
        request: Request<UpdateWorkersRequest>,
    ) -> Result<Response<UpdateWorkersResponse>, Status> {
        measure(&self.state, "UpdateWorkers", async {
            let request = request.into_inner();
            let language = match WorkerLanguage::try_from(request.language)
                .unwrap_or(WorkerLanguage::Unspecified)
            {
                WorkerLanguage::Unspecified => None,
                WorkerLanguage::Rust => Some("rust".into()),
                WorkerLanguage::Go => Some("go".into()),
            };
            let results = workers::update(
                &self.state,
                WorkerUpdateRequest {
                    worker_id: request.worker_id,
                    version: request.version,
                    artifact_url: request.artifact_url,
                    sha256: request.sha256,
                    queue: (!request.queue.is_empty()).then_some(request.queue),
                    language,
                },
            )
            .await
            .map_err(status)?;
            Ok(Response::new(UpdateWorkersResponse {
                results: results
                    .into_iter()
                    .map(|result| WorkerUpdateResult {
                        worker_id: result.worker_id,
                        accepted: result.accepted,
                        error: result.error,
                    })
                    .collect(),
            }))
        })
        .await
    }
}

/// Конвертирует доменный статус воркера в gRPC-представление.
fn worker_status(worker: WorkerStatus) -> GrpcWorkerStatus {
    GrpcWorkerStatus {
        worker_id: worker.worker_id,
        instance_id: worker.instance_id,
        language: match worker.language.as_str() {
            "rust" => WorkerLanguage::Rust as i32,
            "go" => WorkerLanguage::Go as i32,
            _ => WorkerLanguage::Unspecified as i32,
        },
        queue: worker.queue,
        capacity: worker.capacity as u32,
        in_flight: worker.in_flight as u32,
        started_at: worker.started_at,
        last_heartbeat_at: worker.last_heartbeat_at,
        version: worker.version,
        state: match worker.status {
            WorkerState::Online => 1,
            WorkerState::Offline => 2,
        },
        artifact_sha256: worker.artifact_sha256,
    }
}
