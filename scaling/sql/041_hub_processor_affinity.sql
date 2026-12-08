-- P1: reserve durable affinity columns without allowing constrained work.
-- P2 must explicitly remove the temporary guard after every lease route is safe.
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema='wfc_scale' AND table_name='hub_task'
          AND column_name='required_region'
    ) THEN
        ALTER TABLE wfc_scale.hub_task
            ADD COLUMN required_region text,
            ADD COLUMN required_node_id text,
            ADD CONSTRAINT ck_hub_task_affinity_shape CHECK (
                (required_region IS NULL OR required_region COLLATE "C" ~ '^[A-Za-z0-9_.-]{1,128}$')
                AND (required_node_id IS NULL OR (
                    required_region IS NOT NULL AND required_node_id COLLATE "C" ~ '^[A-Za-z0-9_.-]{1,128}$'
                ))
            ),
            ADD CONSTRAINT ck_hub_task_affinity_p1_disabled
                CHECK (required_region IS NULL AND required_node_id IS NULL);
    END IF;
END $$;
