-- Preserve fail-closed placement even for pre-affinity SQL writers.
-- A proof is bound to the newly granted lease epoch; old SQL cannot reuse
-- an earlier proof when reclaiming an expired task.
BEGIN;
ALTER TABLE wfc_scale.hub_task
    ADD COLUMN IF NOT EXISTS affinity_lease_epoch bigint,
    ADD COLUMN IF NOT EXISTS affinity_lease_region text,
    ADD COLUMN IF NOT EXISTS affinity_lease_node_id text;
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conrelid='wfc_scale.hub_task'::regclass
          AND conname='ck_hub_task_affinity_lease'
    ) THEN
        ALTER TABLE wfc_scale.hub_task ADD CONSTRAINT ck_hub_task_affinity_lease CHECK (
            state <> 1 OR required_region IS NULL OR (
                affinity_lease_epoch IS NOT NULL AND affinity_lease_epoch=epoch
                AND affinity_lease_region IS NOT NULL AND affinity_lease_region COLLATE "C"=required_region COLLATE "C"
                AND (required_node_id IS NULL OR (
                    affinity_lease_node_id IS NOT NULL AND affinity_lease_node_id COLLATE "C"=required_node_id COLLATE "C"
                ))
            )
        );
    END IF;
END $$;
-- The replacement guard is installed in the same transaction.
ALTER TABLE wfc_scale.hub_task DROP CONSTRAINT IF EXISTS ck_hub_task_affinity_p1_disabled;
COMMIT;
