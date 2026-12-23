CREATE UNIQUE INDEX IF NOT EXISTS task_requeues_idempotency_idx
ON task_events (task_id, (payload ->> 'requeue_key'))
WHERE event_type = 'task.requeued';

COMMENT ON INDEX task_requeues_idempotency_idx IS 'Одна операция manual requeue на task_id и Idempotency-Key.';
