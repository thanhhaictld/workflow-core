-- Run in a dedicated database after applying migration 044:
-- psql -v ON_ERROR_STOP=1 -f scaling/sql/044_hub_tenant_isolation.sql
-- psql -v ON_ERROR_STOP=1 -f scaling/tests/hub-tenant-isolation.sql
BEGIN;
DO $$
DECLARE
    w uuid := gen_random_uuid();
    t uuid := gen_random_uuid();
    h text := 'isolation-test-' || gen_random_uuid()::text;
BEGIN
    INSERT INTO wfc_scale.hub_workflow(id,hub_id,definition_id,definition_version,partition_id,input_json,step_count)
    VALUES(w,h,'definition',1,0,'{}',1);
    INSERT INTO wfc_scale.hub_task(id,hub_id,partition_id,task_type,task_version,workflow_id,payload)
    VALUES(t,h,0,'activity',1,w,'{}');
    INSERT INTO wfc_scale.hub_task(id,hub_id,partition_id,task_type,task_version,payload)
    VALUES(gen_random_uuid(),h,0,'activity',1,'{}');
    BEGIN
        INSERT INTO wfc_scale.hub_task(id,hub_id,partition_id,task_type,task_version,workflow_id,payload)
        VALUES(gen_random_uuid(),h||'-other',0,'activity',1,w,'{}');
        RAISE EXCEPTION 'Cross-Hub task reference was accepted';
    EXCEPTION WHEN foreign_key_violation THEN NULL;
    END;
    BEGIN
        INSERT INTO wfc_scale.hub_timer(id,workflow_id,hub_id,partition_id,step_index,timer_key,generation,due_at,scheduled_revision)
        VALUES(gen_random_uuid(),w,h||'-other',0,0,'test',1,now(),0);
        RAISE EXCEPTION 'Cross-Hub timer reference was accepted';
    EXCEPTION WHEN foreign_key_violation THEN NULL;
    END;
    BEGIN
        UPDATE wfc_scale.hub_task SET hub_id=h||'-other' WHERE id=t;
        RAISE EXCEPTION 'Task scope change was accepted';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    BEGIN
        UPDATE wfc_scale.hub_workflow SET hub_id=h||'-other' WHERE id=w;
        RAISE EXCEPTION 'Workflow scope change was accepted';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
END $$;
ROLLBACK;
