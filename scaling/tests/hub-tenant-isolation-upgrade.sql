-- Run against an existing 044 install in a disposable test database.
-- The schema CI uses this to seed one bad relationship, assert a rolled-back
-- 045 upgrade, then repair the test row and retry.
\if :seed
INSERT INTO wfc_scale.hub_workflow(id,hub_id,definition_id,definition_version,partition_id,input_json,step_count)
VALUES('00000000-0000-0000-0000-000000000001','upgrade-a','definition',1,0,'{}',1),
      ('00000000-0000-0000-0000-000000000002','upgrade-b','definition',1,0,'{}',1);
INSERT INTO wfc_scale.hub_task(id,hub_id,partition_id,task_type,task_version,workflow_id,payload)
VALUES('00000000-0000-0000-0000-000000000003','upgrade-a',0,'activity',1,
       '00000000-0000-0000-0000-000000000001','{}');
\endif

\if :attempt
INSERT INTO wfc_scale.hub_task_attempt(task_id,epoch,workflow_id,step_index,attempt_number,worker_id)
VALUES('00000000-0000-0000-0000-000000000003',1,'00000000-0000-0000-0000-000000000002',0,1,'test');
\else
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_constraint WHERE conname IN ('fk_hub_attempt_task_scope','fk_hub_event_task_scope'))
    THEN RAISE EXCEPTION 'Failed upgrade left constraints installed'; END IF;
END $$;
\endif

\if :event
INSERT INTO wfc_scale.hub_workflow_event(workflow_id,step_index,task_id,activity_type,event_type)
VALUES('00000000-0000-0000-0000-000000000002',0,'00000000-0000-0000-0000-000000000003','activity','Test');
\endif

\if :repair_attempt
DO $$
BEGIN
    UPDATE wfc_scale.hub_task_attempt SET workflow_id='00000000-0000-0000-0000-000000000001'
    WHERE task_id='00000000-0000-0000-0000-000000000003'
      AND workflow_id='00000000-0000-0000-0000-000000000002';
    IF NOT FOUND THEN RAISE EXCEPTION 'Failed migration altered the attempt'; END IF;
END $$;
\endif

\if :repair_event
DO $$
BEGIN
    UPDATE wfc_scale.hub_workflow_event SET workflow_id='00000000-0000-0000-0000-000000000001'
    WHERE task_id='00000000-0000-0000-0000-000000000003'
      AND workflow_id='00000000-0000-0000-0000-000000000002';
    IF NOT FOUND THEN RAISE EXCEPTION 'Failed migration altered the event'; END IF;
END $$;
\endif
