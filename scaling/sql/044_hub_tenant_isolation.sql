-- Tenant isolation cutover. Apply explicitly after draining legacy worker leases.
-- Existing mismatches/orphans fail validation; never infer tenant ownership.
-- NOT VALID followed by VALIDATE also protects newly written rows.
BEGIN;
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint
        WHERE conrelid='wfc_scale.hub_workflow'::regclass AND conname='uq_hub_workflow_scope') THEN
        ALTER TABLE wfc_scale.hub_workflow ADD CONSTRAINT uq_hub_workflow_scope UNIQUE (hub_id,id);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint
        WHERE conrelid='wfc_scale.hub_task'::regclass AND conname='fk_hub_task_workflow_scope') THEN
        ALTER TABLE wfc_scale.hub_task ADD CONSTRAINT fk_hub_task_workflow_scope
            FOREIGN KEY (hub_id,workflow_id) REFERENCES wfc_scale.hub_workflow(hub_id,id) NOT VALID;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint
        WHERE conrelid='wfc_scale.hub_timer'::regclass AND conname='fk_hub_timer_workflow_scope') THEN
        ALTER TABLE wfc_scale.hub_timer ADD CONSTRAINT fk_hub_timer_workflow_scope
            FOREIGN KEY (hub_id,workflow_id) REFERENCES wfc_scale.hub_workflow(hub_id,id) NOT VALID;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint
        WHERE conrelid='wfc_scale.hub_task'::regclass AND conname='uq_hub_task_workflow_scope') THEN
        ALTER TABLE wfc_scale.hub_task ADD CONSTRAINT uq_hub_task_workflow_scope UNIQUE (workflow_id,id);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint
        WHERE conrelid='wfc_scale.hub_workflow_history'::regclass AND conname='fk_hub_history_task_scope') THEN
        ALTER TABLE wfc_scale.hub_workflow_history ADD CONSTRAINT fk_hub_history_task_scope
            FOREIGN KEY (workflow_id,task_id) REFERENCES wfc_scale.hub_task(workflow_id,id) NOT VALID;
    END IF;
END $$;
ALTER TABLE wfc_scale.hub_task VALIDATE CONSTRAINT fk_hub_task_workflow_scope;
ALTER TABLE wfc_scale.hub_timer VALIDATE CONSTRAINT fk_hub_timer_workflow_scope;
ALTER TABLE wfc_scale.hub_workflow_history VALIDATE CONSTRAINT fk_hub_history_task_scope;

-- The public resource authorization lookup is safe only if its resolved
-- resource identity cannot be reassigned by later runtime mutations.
CREATE OR REPLACE FUNCTION wfc_scale.hub_reject_scope_change()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.hub_id IS DISTINCT FROM OLD.hub_id OR NEW.id IS DISTINCT FROM OLD.id THEN
        RAISE EXCEPTION 'Hub resource identity is immutable' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END $$;
DROP TRIGGER IF EXISTS hub_workflow_scope_immutable ON wfc_scale.hub_workflow;
CREATE TRIGGER hub_workflow_scope_immutable BEFORE UPDATE OF hub_id,id ON wfc_scale.hub_workflow
    FOR EACH ROW EXECUTE FUNCTION wfc_scale.hub_reject_scope_change();
DROP TRIGGER IF EXISTS hub_task_scope_immutable ON wfc_scale.hub_task;
CREATE TRIGGER hub_task_scope_immutable BEFORE UPDATE OF hub_id,id ON wfc_scale.hub_task
    FOR EACH ROW EXECUTE FUNCTION wfc_scale.hub_reject_scope_change();
COMMIT;
