ALTER TABLE task_events
ADD COLUMN IF NOT EXISTS instance_id UUID;

COMMENT ON COLUMN task_events.instance_id IS 'Идентификатор экземпляра воркера, сформировавшего событие.';
