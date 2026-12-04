-- Experiment-only migration; do not add to normal deployment until evaluated.
CREATE TABLE IF NOT EXISTS wfc_scale.hub_experimental_state_owner (
    shard_id integer PRIMARY KEY CHECK (shard_id >= 0 AND shard_id < 64),
    owner_id text NOT NULL,
    epoch bigint NOT NULL CHECK (epoch > 0),
    lease_until timestamptz NOT NULL
);
