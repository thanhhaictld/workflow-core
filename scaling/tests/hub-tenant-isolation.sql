-- Run in a dedicated database after applying migrations 044 and 045:
-- psql -v ON_ERROR_STOP=1 -f scaling/tests/hub-tenant-isolation.sql
BEGIN;
DO $$
DECLARE
    w uuid := gen_random_uuid();
    other_workflow uuid := gen_random_uuid();
    t uuid := gen_random_uuid();
    standalone uuid := gen_random_uuid();
    h text := 'isolation-test-' || gen_random_uuid()::text;
BEGIN
    INSERT INTO wfc_scale.hub_workflow(id,hub_id,definition_id,definition_version,partition_id,input_json,step_count)
    VALUES(w,h,'definition',1,0,'{}',1),
          (other_workflow,h||'-other','definition',1,0,'{}',1);
    INSERT INTO wfc_scale.hub_task(id,hub_id,partition_id,task_type,task_version,workflow_id,payload)
    VALUES(t,h,0,'activity',1,w,'{}');
    INSERT INTO wfc_scale.hub_task(id,hub_id,partition_id,task_type,task_version,payload)
    VALUES(standalone,h,0,'activity',1,'{}');
    INSERT INTO wfc_scale.hub_task_attempt(task_id,epoch,workflow_id,step_index,attempt_number,worker_id)
    VALUES(t,1,w,0,1,'worker');
    INSERT INTO wfc_scale.hub_workflow_event(workflow_id,step_index,task_id,activity_type,event_type)
    VALUES(w,0,t,'activity','Test'),(w,0,NULL,'timer','Test');
    BEGIN
        INSERT INTO wfc_scale.hub_task_attempt(task_id,epoch,workflow_id,step_index,attempt_number,worker_id)
        VALUES(t,2,other_workflow,0,2,'worker');
        RAISE EXCEPTION 'Cross-Hub attempt reference was accepted';
    EXCEPTION WHEN foreign_key_violation THEN NULL;
    END;
    BEGIN
        INSERT INTO wfc_scale.hub_workflow_event(workflow_id,step_index,task_id,activity_type,event_type)
        VALUES(other_workflow,0,t,'activity','Test');
        RAISE EXCEPTION 'Cross-Hub event reference was accepted';
    EXCEPTION WHEN foreign_key_violation THEN NULL;
    END;
    BEGIN
        INSERT INTO wfc_scale.hub_workflow_event(workflow_id,step_index,task_id,activity_type,event_type)
        VALUES(w,0,standalone,'activity','Test');
        RAISE EXCEPTION 'An event linked an unrelated standalone task';
    EXCEPTION WHEN foreign_key_violation THEN NULL;
    END;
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
    DELETE FROM wfc_scale.hub_task WHERE id=t;
    IF EXISTS (SELECT 1 FROM wfc_scale.hub_task_attempt WHERE task_id=t) OR
       NOT EXISTS (SELECT 1 FROM wfc_scale.hub_workflow_event
                   WHERE workflow_id=w AND task_id IS NULL AND activity_type='activity') THEN
        RAISE EXCEPTION 'Task deletion must cascade attempts and retain workflow events';
    END IF;
END $$;
ROLLBACK;
