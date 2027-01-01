-- Upgrade both fresh and existing 044 installations. Validation is atomic.
BEGIN;
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint
        WHERE conrelid='wfc_scale.hub_task_attempt'::regclass AND conname='fk_hub_attempt_task_scope') THEN
        ALTER TABLE wfc_scale.hub_task_attempt ADD CONSTRAINT fk_hub_attempt_task_scope
            FOREIGN KEY (workflow_id,task_id) REFERENCES wfc_scale.hub_task(workflow_id,id)
            ON DELETE CASCADE NOT VALID;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint
        WHERE conrelid='wfc_scale.hub_workflow_event'::regclass AND conname='fk_hub_event_task_scope') THEN
        ALTER TABLE wfc_scale.hub_workflow_event ADD CONSTRAINT fk_hub_event_task_scope
            FOREIGN KEY (workflow_id,task_id) REFERENCES wfc_scale.hub_task(workflow_id,id)
            ON DELETE SET NULL (task_id) NOT VALID;
    END IF;
END $$;
ALTER TABLE wfc_scale.hub_task_attempt VALIDATE CONSTRAINT fk_hub_attempt_task_scope;
ALTER TABLE wfc_scale.hub_workflow_event VALIDATE CONSTRAINT fk_hub_event_task_scope;

-- PostgreSQL looks up referencing rows on task deletion.
CREATE INDEX IF NOT EXISTS ix_hub_workflow_event_task_scope
    ON wfc_scale.hub_workflow_event (task_id,workflow_id) WHERE task_id IS NOT NULL;

-- Shared trust for push session recovery across replica restarts and takeover.
-- Do not rotate on replay or expose to processors.
CREATE TABLE IF NOT EXISTS wfc_scale.hub_push_recovery_key (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    secret bytea NOT NULL CHECK (octet_length(secret)=32)
);
INSERT INTO wfc_scale.hub_push_recovery_key(secret)
VALUES (uuid_send(gen_random_uuid()) || uuid_send(gen_random_uuid()))
ON CONFLICT (singleton) DO NOTHING;
COMMIT;
