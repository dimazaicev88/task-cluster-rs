use crate::domain::{
    AppError, AppResult, WorkerList, WorkerStatus, WorkerUpdateRequest, WorkerUpdateResult,
    is_valid_queue,
};
use crate::state::AppState;
use contracts::protocol::{SCHEMA_VERSION, WorkerLanguage, WorkerUpdate};

pub async fn list(state: &AppState) -> AppResult<WorkerList> {
    Ok(WorkerList {
        workers: state.workers.list().await,
        rollout: state.workers.rollout().await,
    })
}

pub async fn get(state: &AppState, worker_id: &str) -> AppResult<WorkerStatus> {
    state
        .workers
        .get(worker_id)
        .await
        .ok_or_else(|| AppError::NotFound("worker not found".into()))
}

pub async fn update(
    state: &AppState,
    request: WorkerUpdateRequest,
) -> AppResult<Vec<WorkerUpdateResult>> {
    validate_update(&request)?;
    let targets = match &request.worker_id {
        Some(worker_id) => vec![get(state, worker_id).await?],
        None => {
            let workers = state.workers.list().await;
            workers
                .into_iter()
                .filter(|worker| {
                    request
                        .queue
                        .as_ref()
                        .is_none_or(|queue| queue == &worker.queue)
                        && request
                            .language
                            .as_ref()
                            .is_none_or(|language| language == &worker.language)
                })
                .collect::<Vec<_>>()
        }
    };

    let command = WorkerUpdate {
        schema_version: SCHEMA_VERSION,
        version: request.version.clone(),
        artifact_url: request.artifact_url.clone(),
        sha256: request.sha256.clone(),
        queue: request.queue.clone(),
        language: request.language.as_deref().map(|language| match language {
            "rust" => WorkerLanguage::Rust,
            "go" => WorkerLanguage::Go,
            _ => unreachable!("language was validated"),
        }),
    };
    let subject = request
        .worker_id
        .as_ref()
        .map(|worker_id| format!("workers.update.{worker_id}"))
        .unwrap_or_else(|| "workers.update".into());
    state
        .nats
        .publish(subject, serde_json::to_vec(&command)?.into())
        .await
        .map_err(|error| AppError::Internal(error.to_string()))?;
    state.workers.set_rollout(request).await;

    Ok(targets
        .into_iter()
        .map(|worker| WorkerUpdateResult {
            worker_id: worker.worker_id,
            accepted: true,
            error: None,
        })
        .collect())
}

fn validate_update(request: &WorkerUpdateRequest) -> AppResult<()> {
    if request.version.trim().is_empty() {
        return Err(AppError::Invalid("version must not be empty".into()));
    }
    if !(request.artifact_url.starts_with("https://")
        || request.artifact_url.starts_with("http://"))
    {
        return Err(AppError::Invalid(
            "artifact_url must use HTTP or HTTPS".into(),
        ));
    }
    if request.sha256.len() != 64 || !request.sha256.chars().all(|c| c.is_ascii_hexdigit()) {
        return Err(AppError::Invalid(
            "sha256 must contain 64 hexadecimal characters".into(),
        ));
    }
    if let Some(queue) = &request.queue
        && !is_valid_queue(queue)
    {
        return Err(AppError::Invalid("invalid queue filter".into()));
    }
    if let Some(language) = &request.language
        && !matches!(language.as_str(), "rust" | "go")
    {
        return Err(AppError::Invalid("language must be rust or go".into()));
    }
    Ok(())
}
