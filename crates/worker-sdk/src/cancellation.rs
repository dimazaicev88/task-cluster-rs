use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

/// Сведения о выполнении, которому отправлен cooperative cancel.
#[derive(Debug, Clone, Copy)]
pub(crate) struct CancelledExecution {
    /// Уникальный идентификатор локального execution.
    pub execution_id: Uuid,

    /// Номер попытки задачи для audit-события.
    pub attempt: u32,
}

/// Активная попытка задачи в локальном реестре.
struct ActiveExecution {
    /// Токен, который получает сигнал отмены.
    token: CancellationToken,

    /// Номер попытки выполнения.
    attempt: u32,
}

/// Потокобезопасный реестр локальных выполнений для best-effort отмены.
#[derive(Clone, Default)]
pub(crate) struct CancellationRegistry {
    /// Активные executions, сгруппированные по `task_id` и `execution_id`.
    executions: Arc<Mutex<HashMap<String, HashMap<Uuid, ActiveExecution>>>>,
}

impl CancellationRegistry {
    /// Регистрирует новую попытку и возвращает её ID и токен отмены.
    pub fn register(&self, task_id: &str, attempt: u32) -> (Uuid, CancellationToken) {
        let execution_id = Uuid::now_v7();
        let token = CancellationToken::new();
        self.executions
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .entry(task_id.to_string())
            .or_default()
            .insert(
                execution_id,
                ActiveExecution {
                    token: token.clone(),
                    attempt,
                },
            );
        (execution_id, token)
    }

    /// Удаляет завершённое execution без затрагивания других попыток задачи.
    pub fn remove(&self, task_id: &str, execution_id: Uuid) {
        let mut executions = self
            .executions
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(executions_for_task) = executions.get_mut(task_id) {
            executions_for_task.remove(&execution_id);
            if executions_for_task.is_empty() {
                executions.remove(task_id);
            }
        }
    }

    /// Отменяет все локальные executions задачи и возвращает их метаданные.
    pub fn cancel(&self, task_id: &str) -> Vec<CancelledExecution> {
        let executions = self
            .executions
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        executions
            .get(task_id)
            .into_iter()
            .flat_map(|executions| executions.iter())
            .map(|(execution_id, execution)| {
                execution.token.cancel();
                CancelledExecution {
                    execution_id: *execution_id,
                    attempt: execution.attempt,
                }
            })
            .collect()
    }

    /// Инициирует cooperative cancellation всех активных задач при shutdown.
    pub fn cancel_all(&self) {
        let executions = self
            .executions
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        for execution in executions.values().flat_map(HashMap::values) {
            execution.token.cancel();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    /// Проверяет независимую регистрацию и удаление executions одной задачи.
    fn same_task_executions_do_not_replace_each_other() {
        let registry = CancellationRegistry::default();
        let (first_id, first) = registry.register("task", 1);
        let (second_id, second) = registry.register("task", 2);

        let mut cancelled = registry.cancel("task");
        cancelled.sort_by_key(|execution| execution.execution_id);
        assert_eq!(cancelled.len(), 2);
        assert!(first.is_cancelled());
        assert!(second.is_cancelled());

        registry.remove("task", first_id);
        assert!(
            registry
                .cancel("task")
                .iter()
                .any(|execution| { execution.execution_id == second_id && execution.attempt == 2 })
        );
        registry.remove("task", second_id);
        assert!(registry.cancel("task").is_empty());
    }

    #[test]
    /// Проверяет, что отмена неизвестной задачи не создаёт регистрацию.
    fn unknown_task_is_ignored() {
        let registry = CancellationRegistry::default();
        assert!(registry.cancel("unknown").is_empty());
    }
}
