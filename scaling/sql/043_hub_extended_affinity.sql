-- Required labels never fall back. Preference is exclusive until its durable
-- deadline; after that, any hard-eligible worker can take the task.
BEGIN;
ALTER TABLE wfc_scale.hub_task
    ADD COLUMN IF NOT EXISTS preferred_region text,
    ADD COLUMN IF NOT EXISTS preferred_node_id text,
    ADD COLUMN IF NOT EXISTS required_labels jsonb,
    ADD COLUMN IF NOT EXISTS affinity_fallback_seconds integer,
    ADD COLUMN IF NOT EXISTS affinity_fallback_at timestamptz,
    ADD COLUMN IF NOT EXISTS affinity_policy_lease_epoch bigint,
    ADD COLUMN IF NOT EXISTS affinity_policy_lease_region text,
    ADD COLUMN IF NOT EXISTS affinity_policy_lease_node_id text,
    ADD COLUMN IF NOT EXISTS affinity_policy_lease_labels jsonb,
    ADD COLUMN IF NOT EXISTS affinity_policy_lease_at timestamptz;

CREATE OR REPLACE FUNCTION wfc_scale.hub_affinity_labels_valid(labels jsonb)
RETURNS boolean LANGUAGE sql IMMUTABLE AS $$
    SELECT CASE WHEN labels IS NULL THEN true
        WHEN jsonb_typeof(labels) <> 'object' THEN false
        ELSE (SELECT count(*) BETWEEN 1 AND 8 AND
            bool_and(key COLLATE "C" ~ '^[A-Za-z0-9_.-]{1,32}$' AND
                jsonb_typeof(value)='string' AND (value #>> '{}') COLLATE "C" ~ '^[A-Za-z0-9_.-]{1,64}$')
            FROM jsonb_each(labels)) IS TRUE END
$$;

CREATE OR REPLACE FUNCTION wfc_scale.hub_extended_affinity_matches(
    preferred_region text, preferred_node text, required_labels jsonb, fallback_at timestamptz,
    region text, node_id text, labels jsonb, evaluated_at timestamptz)
RETURNS boolean LANGUAGE sql IMMUTABLE AS $$
    SELECT (required_labels IS NULL OR COALESCE(NULLIF(labels,'null'::jsonb),'{}'::jsonb) @> required_labels)
       AND (preferred_region IS NULL OR
            (preferred_region COLLATE "C"=region COLLATE "C" AND
                (preferred_node IS NULL OR preferred_node COLLATE "C"=node_id COLLATE "C"))
            OR evaluated_at>=fallback_at)
$$;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid='wfc_scale.hub_task'::regclass
        AND conname='ck_hub_task_extended_affinity_shape') THEN
        ALTER TABLE wfc_scale.hub_task ADD CONSTRAINT ck_hub_task_extended_affinity_shape CHECK ((
            wfc_scale.hub_affinity_labels_valid(required_labels) AND
            (preferred_region IS NULL AND preferred_node_id IS NULL AND affinity_fallback_seconds IS NULL AND affinity_fallback_at IS NULL
             OR preferred_region IS NOT NULL AND preferred_region COLLATE "C" ~ '^[A-Za-z0-9_.-]{1,128}$'
                AND (preferred_node_id IS NULL OR preferred_node_id COLLATE "C" ~ '^[A-Za-z0-9_.-]{1,128}$')
                AND (required_region IS NULL OR required_region COLLATE "C"=preferred_region COLLATE "C")
                AND (required_node_id IS NULL OR preferred_node_id IS NULL OR required_node_id COLLATE "C"=preferred_node_id COLLATE "C")
                AND affinity_fallback_seconds BETWEEN 0 AND 86400 AND affinity_fallback_at IS NOT NULL)
        ) IS TRUE);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid='wfc_scale.hub_task'::regclass
        AND conname='ck_hub_task_extended_affinity_lease') THEN
        ALTER TABLE wfc_scale.hub_task ADD CONSTRAINT ck_hub_task_extended_affinity_lease CHECK ((
            state<>1 OR (preferred_region IS NULL AND required_labels IS NULL) OR (
                affinity_policy_lease_epoch=epoch AND affinity_policy_lease_at IS NOT NULL
                AND wfc_scale.hub_extended_affinity_matches(preferred_region,preferred_node_id,required_labels,affinity_fallback_at,
                    affinity_policy_lease_region,affinity_policy_lease_node_id,affinity_policy_lease_labels,affinity_policy_lease_at)
            )
        ) IS TRUE);
    END IF;
END $$;
COMMIT;
