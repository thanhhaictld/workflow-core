--
-- PostgreSQL database dump
--
-- Golden wfc_scale schema consolidated from the current supported setup.
-- Keep paired with 001_initial_schema.down.sql for local development undo.


-- Dumped from database version 17.12 (Debian 17.12-1.pgdg13+1)
-- Dumped by pg_dump version 17.12 (Debian 17.12-1.pgdg13+1)

SET statement_timeout = 0;
SET lock_timeout = 0;
SET idle_in_transaction_session_timeout = 0;
SET transaction_timeout = 0;
SET client_encoding = 'UTF8';
SET standard_conforming_strings = on;
SELECT pg_catalog.set_config('search_path', '', false);
SET check_function_bodies = false;
SET xmloption = content;
SET client_min_messages = warning;
SET row_security = off;

--
-- Name: wfc_scale; Type: SCHEMA; Schema: -; Owner: -
--

CREATE SCHEMA wfc_scale;


--
-- Name: hub_affinity_labels_valid(jsonb); Type: FUNCTION; Schema: wfc_scale; Owner: -
--

CREATE FUNCTION wfc_scale.hub_affinity_labels_valid(labels jsonb) RETURNS boolean
    LANGUAGE sql IMMUTABLE
    AS $_$
    SELECT CASE WHEN labels IS NULL THEN true
        WHEN jsonb_typeof(labels) <> 'object' THEN false
        ELSE (SELECT count(*) BETWEEN 1 AND 8 AND
            bool_and(key COLLATE "C" ~ '^[A-Za-z0-9_.-]{1,32}$' AND
                jsonb_typeof(value)='string' AND (value #>> '{}') COLLATE "C" ~ '^[A-Za-z0-9_.-]{1,64}$')
            FROM jsonb_each(labels)) IS TRUE END
$_$;


--
-- Name: hub_extended_affinity_matches(text, text, jsonb, timestamp with time zone, text, text, jsonb, timestamp with time zone); Type: FUNCTION; Schema: wfc_scale; Owner: -
--

CREATE FUNCTION wfc_scale.hub_extended_affinity_matches(preferred_region text, preferred_node text, required_labels jsonb, fallback_at timestamp with time zone, region text, node_id text, labels jsonb, evaluated_at timestamp with time zone) RETURNS boolean
    LANGUAGE sql IMMUTABLE
    AS $$
    SELECT (required_labels IS NULL OR COALESCE(NULLIF(labels,'null'::jsonb),'{}'::jsonb) @> required_labels)
       AND (preferred_region IS NULL OR
            (preferred_region COLLATE "C"=region COLLATE "C" AND
                (preferred_node IS NULL OR preferred_node COLLATE "C"=node_id COLLATE "C"))
            OR evaluated_at>=fallback_at)
$$;


--
-- Name: hub_guard_unconstrained_admission(); Type: FUNCTION; Schema: wfc_scale; Owner: -
--

CREATE FUNCTION wfc_scale.hub_guard_unconstrained_admission() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    UPDATE wfc_scale.hub_task SET admission=0 WHERE id=NEW.task_id AND admission=1;
    RETURN NEW;
END;
$$;


--
-- Name: hub_signal_ready_insert(); Type: FUNCTION; Schema: wfc_scale; Owner: -
--

CREATE FUNCTION wfc_scale.hub_signal_ready_insert() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF current_setting('wfc.hub_notification_outbox', true) = 'on' THEN
        INSERT INTO wfc_scale.hub_notification_outbox(hub_id, matching_payload)
        SELECT hub_id, json_build_object('hub',hub_id,'partition',partition_id,'kind','signal')::text
        FROM (
            SELECT DISTINCT hub_id,partition_id FROM hub_inserted
            WHERE state=0 AND due_at<=statement_timestamp() AND octet_length(hub_id)<=80
        ) AS hints;
    ELSE
        PERFORM pg_notify('wfc_hub_task_ready',hub_id),
                pg_notify('wfc_hub_matching_ready',
                    json_build_object('hub',hub_id,'partition',bucket,'kind','signal')::text)
        FROM (
            SELECT DISTINCT hub_id,(partition_id % 64) AS bucket FROM hub_inserted
            WHERE state=0 AND due_at<=statement_timestamp() AND octet_length(hub_id)<=80
        ) AS hints;
    END IF;
    RETURN NULL;
END;
$$;


--
-- Name: hub_signal_ready_update(); Type: FUNCTION; Schema: wfc_scale; Owner: -
--

CREATE FUNCTION wfc_scale.hub_signal_ready_update() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF current_setting('wfc.hub_notification_outbox', true) = 'on' THEN
        INSERT INTO wfc_scale.hub_notification_outbox(hub_id, matching_payload)
        SELECT hub_id, json_build_object('hub',hub_id,'partition',partition_id,'kind','signal')::text
        FROM (
            SELECT DISTINCT n.hub_id,n.partition_id
            FROM hub_updated n JOIN hub_previous p ON p.id=n.id
            WHERE n.state=0 AND n.due_at<=statement_timestamp()
              AND (p.state<>0 OR p.due_at>statement_timestamp())
              AND octet_length(n.hub_id)<=80
        ) AS hints;
    ELSE
        PERFORM pg_notify('wfc_hub_task_ready',hub_id),
                pg_notify('wfc_hub_matching_ready',
                    json_build_object('hub',hub_id,'partition',bucket,'kind','signal')::text)
        FROM (
            SELECT DISTINCT n.hub_id,(n.partition_id % 64) AS bucket
            FROM hub_updated n JOIN hub_previous p ON p.id=n.id
            WHERE n.state=0 AND n.due_at<=statement_timestamp()
              AND (p.state<>0 OR p.due_at>statement_timestamp())
              AND octet_length(n.hub_id)<=80
        ) AS hints;
    END IF;
    RETURN NULL;
END;
$$;


SET default_tablespace = '';

SET default_table_access_method = heap;

--
-- Name: definition_version; Type: TABLE; Schema: wfc_scale; Owner: -
--

CREATE TABLE wfc_scale.definition_version (
    definition_id text NOT NULL,
    version integer NOT NULL,
    schema_format integer DEFAULT 1 NOT NULL,
    schema_json jsonb NOT NULL,
    schema_sha256 text NOT NULL,
    registered_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT definition_version_schema_sha256_check CHECK ((length(schema_sha256) = 64)),
    CONSTRAINT definition_version_version_check CHECK ((version > 0))
);


--
-- Name: execution_history; Type: TABLE; Schema: wfc_scale; Owner: -
--

CREATE TABLE wfc_scale.execution_history (
    history_id bigint NOT NULL,
    workflow_id uuid NOT NULL,
    recorded_at timestamp with time zone DEFAULT clock_timestamp() NOT NULL,
    occurred_at timestamp with time zone DEFAULT clock_timestamp() NOT NULL,
    event_type text NOT NULL,
    work_item_id uuid,
    execution_pointer_id text,
    step_id integer,
    step_attempt_id uuid,
    revision bigint,
    details jsonb,
    CONSTRAINT ck_execution_history_type CHECK (((length(event_type) >= 1) AND (length(event_type) <= 100)))
);


--
-- Name: execution_history_history_id_seq; Type: SEQUENCE; Schema: wfc_scale; Owner: -
--

ALTER TABLE wfc_scale.execution_history ALTER COLUMN history_id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME wfc_scale.execution_history_history_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);


--
-- Name: hub_activity_registration; Type: TABLE; Schema: wfc_scale; Owner: -
--

CREATE TABLE wfc_scale.hub_activity_registration (
    hub_id text NOT NULL,
    activity_type text NOT NULL,
    version integer NOT NULL,
    partitions integer NOT NULL,
    hub_concurrency integer NOT NULL,
    activity_concurrency integer NOT NULL,
    resource_name text,
    resource_field text,
    resource_capacity integer DEFAULT 1 NOT NULL,
    resource_fifo boolean DEFAULT false NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    contract jsonb,
    revision bigint DEFAULT 1 NOT NULL,
    execution_policy text DEFAULT 'Legacy'::text NOT NULL,
    CONSTRAINT ck_hub_activity_execution_policy CHECK ((execution_policy = ANY (ARRAY['Legacy'::text, 'Unordered'::text, 'PartitionSerial'::text, 'KeyedExclusive'::text, 'KeyedFifo'::text, 'KeyedBounded'::text]))),
    CONSTRAINT ck_hub_resource_pair CHECK (((resource_name IS NULL) = (resource_field IS NULL))),
    CONSTRAINT hub_activity_registration_activity_concurrency_check CHECK ((activity_concurrency > 0)),
    CONSTRAINT hub_activity_registration_hub_concurrency_check CHECK ((hub_concurrency > 0)),
    CONSTRAINT hub_activity_registration_partitions_check CHECK (((partitions >= 1) AND (partitions <= 4096))),
    CONSTRAINT hub_activity_registration_resource_capacity_check CHECK ((resource_capacity > 0)),
    CONSTRAINT hub_activity_registration_revision_check CHECK ((revision > 0)),
    CONSTRAINT hub_activity_registration_version_check CHECK ((version > 0))
);


--
-- Name: hub_definition; Type: TABLE; Schema: wfc_scale; Owner: -
--

CREATE TABLE wfc_scale.hub_definition (
    hub_id text NOT NULL,
    definition_id text NOT NULL,
    version integer NOT NULL,
    partitions integer NOT NULL,
    step_count integer NOT NULL,
    metadata jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT hub_definition_partitions_check CHECK (((partitions >= 1) AND (partitions <= 4096))),
    CONSTRAINT hub_definition_step_count_check CHECK (((step_count >= 1) AND (step_count <= 128))),
    CONSTRAINT hub_definition_version_check CHECK ((version > 0))
);


--
-- Name: hub_matching_owner; Type: TABLE; Schema: wfc_scale; Owner: -
--

CREATE TABLE wfc_scale.hub_matching_owner (
    hub_id text NOT NULL,
    owner_id text NOT NULL,
    owner_url text NOT NULL,
    epoch bigint DEFAULT 1 NOT NULL,
    lease_until timestamp with time zone NOT NULL,
    updated_at timestamp with time zone DEFAULT clock_timestamp() NOT NULL,
    CONSTRAINT hub_matching_owner_epoch_check CHECK ((epoch > 0))
);


--
-- Name: hub_matching_partition_config; Type: TABLE; Schema: wfc_scale; Owner: -
--

CREATE TABLE wfc_scale.hub_matching_partition_config (
    hub_id text NOT NULL,
    partition_count integer NOT NULL,
    created_at timestamp with time zone DEFAULT clock_timestamp() NOT NULL,
    CONSTRAINT hub_matching_partition_config_partition_count_check CHECK (((partition_count >= 1) AND (partition_count <= 64)))
);


--
-- Name: hub_matching_partition_owner; Type: TABLE; Schema: wfc_scale; Owner: -
--

CREATE TABLE wfc_scale.hub_matching_partition_owner (
    hub_id text NOT NULL,
    matching_partition integer NOT NULL,
    owner_id text NOT NULL,
    owner_url text NOT NULL,
    epoch bigint DEFAULT 1 NOT NULL,
    lease_until timestamp with time zone NOT NULL,
    updated_at timestamp with time zone DEFAULT clock_timestamp() NOT NULL,
    CONSTRAINT hub_matching_partition_owner_epoch_check CHECK ((epoch > 0)),
    CONSTRAINT hub_matching_partition_owner_matching_partition_check CHECK (((matching_partition >= 0) AND (matching_partition <= 63)))
);


--
-- Name: hub_monitor_sample; Type: TABLE; Schema: wfc_scale; Owner: -
--

CREATE TABLE wfc_scale.hub_monitor_sample (
    bucket timestamp with time zone NOT NULL,
    hub_id text NOT NULL,
    ready_activities bigint NOT NULL,
    leased_activities bigint NOT NULL,
    runnable_workflows bigint NOT NULL
);


--
-- Name: hub_native_event; Type: TABLE; Schema: wfc_scale; Owner: -
--

CREATE TABLE wfc_scale.hub_native_event (
    id bigint NOT NULL,
    hub_id text NOT NULL,
    event_name text NOT NULL,
    event_key text NOT NULL,
    data jsonb NOT NULL,
    effective_at timestamp with time zone NOT NULL,
    request_key text NOT NULL
);


--
-- Name: hub_native_event_id_seq; Type: SEQUENCE; Schema: wfc_scale; Owner: -
--

ALTER TABLE wfc_scale.hub_native_event ALTER COLUMN id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME wfc_scale.hub_native_event_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);


--
-- Name: hub_native_inbox; Type: TABLE; Schema: wfc_scale; Owner: -
--

CREATE TABLE wfc_scale.hub_native_inbox (
    id bigint NOT NULL,
    workflow_id uuid NOT NULL,
    pointer_id text NOT NULL,
    kind text NOT NULL,
    source_key text NOT NULL,
    payload jsonb NOT NULL,
    consumed boolean DEFAULT false NOT NULL,
    created_at timestamp with time zone DEFAULT clock_timestamp() NOT NULL
);


--
-- Name: hub_native_inbox_id_seq; Type: SEQUENCE; Schema: wfc_scale; Owner: -
--

ALTER TABLE wfc_scale.hub_native_inbox ALTER COLUMN id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME wfc_scale.hub_native_inbox_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);


--
-- Name: hub_native_status_request; Type: TABLE; Schema: wfc_scale; Owner: -
--

CREATE TABLE wfc_scale.hub_native_status_request (
    workflow_id uuid NOT NULL,
    request_key text NOT NULL,
    status text NOT NULL
);


--
-- Name: hub_native_subscription; Type: TABLE; Schema: wfc_scale; Owner: -
--

CREATE TABLE wfc_scale.hub_native_subscription (
    workflow_id uuid NOT NULL,
    pointer_id text NOT NULL,
    event_name text NOT NULL,
    event_key text NOT NULL,
    as_of timestamp with time zone NOT NULL
);


--
-- Name: hub_notification_outbox; Type: TABLE; Schema: wfc_scale; Owner: -
--

CREATE TABLE wfc_scale.hub_notification_outbox (
    id bigint NOT NULL,
    hub_id text NOT NULL,
    matching_payload text NOT NULL,
    created_at timestamp with time zone DEFAULT clock_timestamp() NOT NULL
);


--
-- Name: hub_notification_outbox_id_seq; Type: SEQUENCE; Schema: wfc_scale; Owner: -
--

ALTER TABLE wfc_scale.hub_notification_outbox ALTER COLUMN id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME wfc_scale.hub_notification_outbox_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);


--
-- Name: hub_resource; Type: TABLE; Schema: wfc_scale; Owner: -
--

CREATE TABLE wfc_scale.hub_resource (
    resource_key text NOT NULL,
    capacity integer NOT NULL,
    strict_fifo boolean NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT hub_resource_capacity_check CHECK ((capacity > 0))
);


--
-- Name: hub_rollout_boundary; Type: TABLE; Schema: wfc_scale; Owner: -
--

CREATE TABLE wfc_scale.hub_rollout_boundary (
    name text NOT NULL,
    applied_at timestamp with time zone DEFAULT clock_timestamp() NOT NULL
);


--
-- Name: hub_task; Type: TABLE; Schema: wfc_scale; Owner: -
--

CREATE TABLE wfc_scale.hub_task (
    sequence bigint NOT NULL,
    id uuid NOT NULL,
    hub_id text NOT NULL,
    partition_id integer NOT NULL,
    task_type text NOT NULL,
    task_version integer NOT NULL,
    workflow_id uuid,
    payload jsonb NOT NULL,
    state smallint DEFAULT 0 NOT NULL,
    due_at timestamp with time zone DEFAULT now() NOT NULL,
    owner text,
    last_owner text,
    epoch bigint DEFAULT 0 NOT NULL,
    lease_until timestamp with time zone,
    attempts integer DEFAULT 0 NOT NULL,
    max_attempts integer DEFAULT 5 NOT NULL,
    result_json jsonb,
    last_error text,
    request_key text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    workflow_step integer,
    execution_pointer_id text,
    native_step_id integer,
    dispatch_key text,
    admission smallint DEFAULT 1 NOT NULL,
    required_region text,
    required_node_id text,
    affinity_lease_epoch bigint,
    affinity_lease_region text,
    affinity_lease_node_id text,
    preferred_region text,
    preferred_node_id text,
    required_labels jsonb,
    affinity_fallback_seconds integer,
    affinity_fallback_at timestamp with time zone,
    affinity_policy_lease_epoch bigint,
    affinity_policy_lease_region text,
    affinity_policy_lease_node_id text,
    affinity_policy_lease_labels jsonb,
    affinity_policy_lease_at timestamp with time zone,
    CONSTRAINT ck_hub_task_affinity_lease CHECK (((state <> 1) OR (required_region IS NULL) OR ((affinity_lease_epoch IS NOT NULL) AND (affinity_lease_epoch = epoch) AND (affinity_lease_region IS NOT NULL) AND ((affinity_lease_region COLLATE "C") = (required_region COLLATE "C")) AND ((required_node_id IS NULL) OR ((affinity_lease_node_id IS NOT NULL) AND ((affinity_lease_node_id COLLATE "C") = (required_node_id COLLATE "C"))))))),
    CONSTRAINT ck_hub_task_affinity_shape CHECK ((((required_region IS NULL) OR ((required_region COLLATE "C") ~ '^[A-Za-z0-9_.-]{1,128}$'::text)) AND ((required_node_id IS NULL) OR ((required_region IS NOT NULL) AND ((required_node_id COLLATE "C") ~ '^[A-Za-z0-9_.-]{1,128}$'::text))))),
    CONSTRAINT ck_hub_task_extended_affinity_lease CHECK ((((state <> 1) OR ((preferred_region IS NULL) AND (required_labels IS NULL)) OR ((affinity_policy_lease_epoch = epoch) AND (affinity_policy_lease_at IS NOT NULL) AND wfc_scale.hub_extended_affinity_matches(preferred_region, preferred_node_id, required_labels, affinity_fallback_at, affinity_policy_lease_region, affinity_policy_lease_node_id, affinity_policy_lease_labels, affinity_policy_lease_at))) IS TRUE)),
    CONSTRAINT ck_hub_task_extended_affinity_shape CHECK (((wfc_scale.hub_affinity_labels_valid(required_labels) AND (((preferred_region IS NULL) AND (preferred_node_id IS NULL) AND (affinity_fallback_seconds IS NULL) AND (affinity_fallback_at IS NULL)) OR ((preferred_region IS NOT NULL) AND ((preferred_region COLLATE "C") ~ '^[A-Za-z0-9_.-]{1,128}$'::text) AND ((preferred_node_id IS NULL) OR ((preferred_node_id COLLATE "C") ~ '^[A-Za-z0-9_.-]{1,128}$'::text)) AND ((required_region IS NULL) OR ((required_region COLLATE "C") = (preferred_region COLLATE "C"))) AND ((required_node_id IS NULL) OR (preferred_node_id IS NULL) OR ((required_node_id COLLATE "C") = (preferred_node_id COLLATE "C"))) AND ((affinity_fallback_seconds >= 0) AND (affinity_fallback_seconds <= 86400)) AND (affinity_fallback_at IS NOT NULL)))) IS TRUE)),
    CONSTRAINT ck_hub_task_lease CHECK (((state <> 1) OR ((owner IS NOT NULL) AND (lease_until IS NOT NULL)))),
    CONSTRAINT hub_task_admission_check CHECK ((((admission >= 0) AND (admission <= 126)) AND ((admission <= 1) OR (((admission)::integer % 2) = 0)))),
    CONSTRAINT hub_task_max_attempts_check CHECK ((max_attempts > 0)),
    CONSTRAINT hub_task_partition_id_check CHECK ((partition_id >= 0)),
    CONSTRAINT hub_task_state_check CHECK (((state >= 0) AND (state <= 3))),
    CONSTRAINT hub_task_task_version_check CHECK ((task_version > 0))
);


--
-- Name: hub_task_attempt; Type: TABLE; Schema: wfc_scale; Owner: -
--

CREATE TABLE wfc_scale.hub_task_attempt (
    task_id uuid NOT NULL,
    epoch bigint NOT NULL,
    workflow_id uuid NOT NULL,
    step_index integer NOT NULL,
    attempt_number integer NOT NULL,
    worker_id text NOT NULL,
    claimed_at timestamp with time zone DEFAULT clock_timestamp() NOT NULL,
    finished_at timestamp with time zone,
    outcome text DEFAULT 'Leased'::text NOT NULL,
    CONSTRAINT ck_hub_attempt_finish CHECK ((((outcome = 'Leased'::text) AND (finished_at IS NULL)) OR ((outcome <> 'Leased'::text) AND (finished_at IS NOT NULL)))),
    CONSTRAINT hub_task_attempt_attempt_number_check CHECK ((attempt_number > 0)),
    CONSTRAINT hub_task_attempt_epoch_check CHECK ((epoch > 0)),
    CONSTRAINT hub_task_attempt_outcome_check CHECK ((outcome = ANY (ARRAY['Leased'::text, 'Completed'::text, 'RetryScheduled'::text, 'Failed'::text, 'LeaseExpired'::text, 'Cancelled'::text]))),
    CONSTRAINT hub_task_attempt_step_index_check CHECK ((step_index >= 0))
);


--
-- Name: hub_task_constraint; Type: TABLE; Schema: wfc_scale; Owner: -
--

CREATE TABLE wfc_scale.hub_task_constraint (
    task_id uuid NOT NULL,
    resource_key text NOT NULL
);


--
-- Name: hub_task_sequence_seq; Type: SEQUENCE; Schema: wfc_scale; Owner: -
--

ALTER TABLE wfc_scale.hub_task ALTER COLUMN sequence ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME wfc_scale.hub_task_sequence_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);


--
-- Name: hub_timer; Type: TABLE; Schema: wfc_scale; Owner: -
--

CREATE TABLE wfc_scale.hub_timer (
    id uuid NOT NULL,
    workflow_id uuid NOT NULL,
    hub_id text NOT NULL,
    partition_id integer NOT NULL,
    step_index integer NOT NULL,
    timer_key text NOT NULL,
    generation bigint NOT NULL,
    due_at timestamp with time zone NOT NULL,
    state smallint DEFAULT 0 NOT NULL,
    scheduled_revision bigint NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    fired_at timestamp with time zone,
    cancelled_at timestamp with time zone,
    execution_pointer_id text,
    CONSTRAINT hub_timer_generation_check CHECK ((generation > 0)),
    CONSTRAINT hub_timer_state_check CHECK (((state >= 0) AND (state <= 2))),
    CONSTRAINT hub_timer_step_index_check CHECK ((step_index >= 0))
);


--
-- Name: hub_workflow; Type: TABLE; Schema: wfc_scale; Owner: -
--

CREATE TABLE wfc_scale.hub_workflow (
    id uuid NOT NULL,
    hub_id text NOT NULL,
    definition_id text NOT NULL,
    definition_version integer NOT NULL,
    partition_id integer NOT NULL,
    run_id text,
    input_json jsonb NOT NULL,
    results_json jsonb DEFAULT '{}'::jsonb NOT NULL,
    state smallint DEFAULT 0 NOT NULL,
    next_step integer DEFAULT 0 NOT NULL,
    step_count integer NOT NULL,
    idempotency_key text,
    last_error text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    completed_at timestamp with time zone,
    execution_mode text DEFAULT 'inline'::text NOT NULL,
    revision bigint DEFAULT 0 NOT NULL,
    waiting_for text,
    processor_state jsonb DEFAULT '{}'::jsonb NOT NULL,
    native_snapshot jsonb,
    native_status text DEFAULT 'Runnable'::text NOT NULL,
    business_policy_compatibility boolean DEFAULT false NOT NULL,
    CONSTRAINT hub_workflow_definition_version_check CHECK ((definition_version > 0)),
    CONSTRAINT hub_workflow_partition_id_check CHECK ((partition_id >= 0)),
    CONSTRAINT hub_workflow_state_check CHECK (((state >= 0) AND (state <= 3))),
    CONSTRAINT hub_workflow_step_count_check CHECK ((step_count > 0))
);


--
-- Name: hub_workflow_event; Type: TABLE; Schema: wfc_scale; Owner: -
--

CREATE TABLE wfc_scale.hub_workflow_event (
    id bigint NOT NULL,
    workflow_id uuid NOT NULL,
    step_index integer NOT NULL,
    task_id uuid,
    activity_type text NOT NULL,
    event_type text NOT NULL,
    occurred_at timestamp with time zone DEFAULT clock_timestamp() NOT NULL,
    payload jsonb,
    correlation_id text,
    execution_pointer_id text,
    parent_pointer_id text,
    scope jsonb,
    attempt integer
);


--
-- Name: hub_workflow_event_id_seq; Type: SEQUENCE; Schema: wfc_scale; Owner: -
--

ALTER TABLE wfc_scale.hub_workflow_event ALTER COLUMN id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME wfc_scale.hub_workflow_event_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);


--
-- Name: hub_workflow_history; Type: TABLE; Schema: wfc_scale; Owner: -
--

CREATE TABLE wfc_scale.hub_workflow_history (
    workflow_id uuid NOT NULL,
    step_index integer NOT NULL,
    task_id uuid NOT NULL,
    event_type text NOT NULL,
    payload jsonb,
    occurred_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: request_dedupe; Type: TABLE; Schema: wfc_scale; Owner: -
--

CREATE TABLE wfc_scale.request_dedupe (
    kind text NOT NULL,
    request_key text NOT NULL,
    resource_id uuid NOT NULL,
    payload_hash bytea NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ck_request_kind CHECK ((kind = ANY (ARRAY['workflow'::text, 'event'::text])))
);


--
-- Name: signal_delivery; Type: TABLE; Schema: wfc_scale; Owner: -
--

CREATE TABLE wfc_scale.signal_delivery (
    event_id uuid NOT NULL,
    subscription_id uuid NOT NULL,
    delivered_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: signal_event; Type: TABLE; Schema: wfc_scale; Owner: -
--

CREATE TABLE wfc_scale.signal_event (
    id uuid NOT NULL,
    event_name text NOT NULL,
    event_key text NOT NULL,
    payload text NOT NULL,
    effective_at timestamp with time zone NOT NULL,
    processed boolean DEFAULT false NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: work_item; Type: TABLE; Schema: wfc_scale; Owner: -
--

CREATE TABLE wfc_scale.work_item (
    id uuid NOT NULL,
    queue_name text NOT NULL,
    item_key text NOT NULL,
    item_id uuid NOT NULL,
    due_at timestamp with time zone NOT NULL,
    state smallint DEFAULT 0 NOT NULL,
    owner text,
    epoch bigint DEFAULT 0 NOT NULL,
    lease_until timestamp with time zone,
    attempts integer DEFAULT 0 NOT NULL,
    last_error text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ck_work_attempts CHECK ((attempts >= 0)),
    CONSTRAINT ck_work_state CHECK (((state >= 0) AND (state <= 3)))
);


--
-- Name: workflow_gate; Type: TABLE; Schema: wfc_scale; Owner: -
--

CREATE TABLE wfc_scale.workflow_gate (
    workflow_id uuid NOT NULL,
    owner text,
    epoch bigint DEFAULT 0 NOT NULL,
    revision bigint DEFAULT 0 NOT NULL,
    lease_until timestamp with time zone
);


--
-- Name: definition_version definition_version_pkey; Type: CONSTRAINT; Schema: wfc_scale; Owner: -
--

ALTER TABLE ONLY wfc_scale.definition_version
    ADD CONSTRAINT definition_version_pkey PRIMARY KEY (definition_id, version);


--
-- Name: execution_history execution_history_pkey; Type: CONSTRAINT; Schema: wfc_scale; Owner: -
--

ALTER TABLE ONLY wfc_scale.execution_history
    ADD CONSTRAINT execution_history_pkey PRIMARY KEY (history_id);


--
-- Name: hub_activity_registration hub_activity_registration_pkey; Type: CONSTRAINT; Schema: wfc_scale; Owner: -
--

ALTER TABLE ONLY wfc_scale.hub_activity_registration
    ADD CONSTRAINT hub_activity_registration_pkey PRIMARY KEY (hub_id, activity_type, version);


--
-- Name: hub_definition hub_definition_pkey; Type: CONSTRAINT; Schema: wfc_scale; Owner: -
--

ALTER TABLE ONLY wfc_scale.hub_definition
    ADD CONSTRAINT hub_definition_pkey PRIMARY KEY (hub_id, definition_id, version);


--
-- Name: hub_matching_owner hub_matching_owner_pkey; Type: CONSTRAINT; Schema: wfc_scale; Owner: -
--

ALTER TABLE ONLY wfc_scale.hub_matching_owner
    ADD CONSTRAINT hub_matching_owner_pkey PRIMARY KEY (hub_id);


--
-- Name: hub_matching_partition_config hub_matching_partition_config_pkey; Type: CONSTRAINT; Schema: wfc_scale; Owner: -
--

ALTER TABLE ONLY wfc_scale.hub_matching_partition_config
    ADD CONSTRAINT hub_matching_partition_config_pkey PRIMARY KEY (hub_id);


--
-- Name: hub_matching_partition_owner hub_matching_partition_owner_pkey; Type: CONSTRAINT; Schema: wfc_scale; Owner: -
--

ALTER TABLE ONLY wfc_scale.hub_matching_partition_owner
    ADD CONSTRAINT hub_matching_partition_owner_pkey PRIMARY KEY (hub_id, matching_partition);


--
-- Name: hub_monitor_sample hub_monitor_sample_pkey; Type: CONSTRAINT; Schema: wfc_scale; Owner: -
--

ALTER TABLE ONLY wfc_scale.hub_monitor_sample
    ADD CONSTRAINT hub_monitor_sample_pkey PRIMARY KEY (bucket, hub_id);


--
-- Name: hub_native_event hub_native_event_hub_id_request_key_key; Type: CONSTRAINT; Schema: wfc_scale; Owner: -
--

ALTER TABLE ONLY wfc_scale.hub_native_event
    ADD CONSTRAINT hub_native_event_hub_id_request_key_key UNIQUE (hub_id, request_key);


--
-- Name: hub_native_event hub_native_event_pkey; Type: CONSTRAINT; Schema: wfc_scale; Owner: -
--

ALTER TABLE ONLY wfc_scale.hub_native_event
    ADD CONSTRAINT hub_native_event_pkey PRIMARY KEY (id);


--
-- Name: hub_native_inbox hub_native_inbox_pkey; Type: CONSTRAINT; Schema: wfc_scale; Owner: -
--

ALTER TABLE ONLY wfc_scale.hub_native_inbox
    ADD CONSTRAINT hub_native_inbox_pkey PRIMARY KEY (id);


--
-- Name: hub_native_inbox hub_native_inbox_workflow_id_pointer_id_kind_source_key_key; Type: CONSTRAINT; Schema: wfc_scale; Owner: -
--

ALTER TABLE ONLY wfc_scale.hub_native_inbox
    ADD CONSTRAINT hub_native_inbox_workflow_id_pointer_id_kind_source_key_key UNIQUE (workflow_id, pointer_id, kind, source_key);


--
-- Name: hub_native_status_request hub_native_status_request_pkey; Type: CONSTRAINT; Schema: wfc_scale; Owner: -
--

ALTER TABLE ONLY wfc_scale.hub_native_status_request
    ADD CONSTRAINT hub_native_status_request_pkey PRIMARY KEY (workflow_id, request_key);


--
-- Name: hub_native_subscription hub_native_subscription_pkey; Type: CONSTRAINT; Schema: wfc_scale; Owner: -
--

ALTER TABLE ONLY wfc_scale.hub_native_subscription
    ADD CONSTRAINT hub_native_subscription_pkey PRIMARY KEY (workflow_id, pointer_id);


--
-- Name: hub_notification_outbox hub_notification_outbox_pkey; Type: CONSTRAINT; Schema: wfc_scale; Owner: -
--

ALTER TABLE ONLY wfc_scale.hub_notification_outbox
    ADD CONSTRAINT hub_notification_outbox_pkey PRIMARY KEY (id);


--
-- Name: hub_resource hub_resource_pkey; Type: CONSTRAINT; Schema: wfc_scale; Owner: -
--

ALTER TABLE ONLY wfc_scale.hub_resource
    ADD CONSTRAINT hub_resource_pkey PRIMARY KEY (resource_key);


--
-- Name: hub_rollout_boundary hub_rollout_boundary_pkey; Type: CONSTRAINT; Schema: wfc_scale; Owner: -
--

ALTER TABLE ONLY wfc_scale.hub_rollout_boundary
    ADD CONSTRAINT hub_rollout_boundary_pkey PRIMARY KEY (name);


--
-- Name: hub_task_attempt hub_task_attempt_pkey; Type: CONSTRAINT; Schema: wfc_scale; Owner: -
--

ALTER TABLE ONLY wfc_scale.hub_task_attempt
    ADD CONSTRAINT hub_task_attempt_pkey PRIMARY KEY (task_id, epoch);


--
-- Name: hub_task_constraint hub_task_constraint_pkey; Type: CONSTRAINT; Schema: wfc_scale; Owner: -
--

ALTER TABLE ONLY wfc_scale.hub_task_constraint
    ADD CONSTRAINT hub_task_constraint_pkey PRIMARY KEY (task_id, resource_key);


--
-- Name: hub_task hub_task_pkey; Type: CONSTRAINT; Schema: wfc_scale; Owner: -
--

ALTER TABLE ONLY wfc_scale.hub_task
    ADD CONSTRAINT hub_task_pkey PRIMARY KEY (id);


--
-- Name: hub_task hub_task_sequence_key; Type: CONSTRAINT; Schema: wfc_scale; Owner: -
--

ALTER TABLE ONLY wfc_scale.hub_task
    ADD CONSTRAINT hub_task_sequence_key UNIQUE (sequence);


--
-- Name: hub_timer hub_timer_pkey; Type: CONSTRAINT; Schema: wfc_scale; Owner: -
--

ALTER TABLE ONLY wfc_scale.hub_timer
    ADD CONSTRAINT hub_timer_pkey PRIMARY KEY (id);


--
-- Name: hub_timer hub_timer_workflow_id_timer_key_generation_key; Type: CONSTRAINT; Schema: wfc_scale; Owner: -
--

ALTER TABLE ONLY wfc_scale.hub_timer
    ADD CONSTRAINT hub_timer_workflow_id_timer_key_generation_key UNIQUE (workflow_id, timer_key, generation);


--
-- Name: hub_workflow_event hub_workflow_event_pkey; Type: CONSTRAINT; Schema: wfc_scale; Owner: -
--

ALTER TABLE ONLY wfc_scale.hub_workflow_event
    ADD CONSTRAINT hub_workflow_event_pkey PRIMARY KEY (id);


--
-- Name: hub_workflow_history hub_workflow_history_pkey; Type: CONSTRAINT; Schema: wfc_scale; Owner: -
--

ALTER TABLE ONLY wfc_scale.hub_workflow_history
    ADD CONSTRAINT hub_workflow_history_pkey PRIMARY KEY (workflow_id, task_id, event_type);


--
-- Name: hub_workflow hub_workflow_pkey; Type: CONSTRAINT; Schema: wfc_scale; Owner: -
--

ALTER TABLE ONLY wfc_scale.hub_workflow
    ADD CONSTRAINT hub_workflow_pkey PRIMARY KEY (id);


--
-- Name: request_dedupe request_dedupe_pkey; Type: CONSTRAINT; Schema: wfc_scale; Owner: -
--

ALTER TABLE ONLY wfc_scale.request_dedupe
    ADD CONSTRAINT request_dedupe_pkey PRIMARY KEY (kind, request_key);


--
-- Name: signal_delivery signal_delivery_pkey; Type: CONSTRAINT; Schema: wfc_scale; Owner: -
--

ALTER TABLE ONLY wfc_scale.signal_delivery
    ADD CONSTRAINT signal_delivery_pkey PRIMARY KEY (event_id, subscription_id);


--
-- Name: signal_event signal_event_pkey; Type: CONSTRAINT; Schema: wfc_scale; Owner: -
--

ALTER TABLE ONLY wfc_scale.signal_event
    ADD CONSTRAINT signal_event_pkey PRIMARY KEY (id);


--
-- Name: work_item work_item_pkey; Type: CONSTRAINT; Schema: wfc_scale; Owner: -
--

ALTER TABLE ONLY wfc_scale.work_item
    ADD CONSTRAINT work_item_pkey PRIMARY KEY (id);


--
-- Name: work_item work_item_queue_name_item_key_key; Type: CONSTRAINT; Schema: wfc_scale; Owner: -
--

ALTER TABLE ONLY wfc_scale.work_item
    ADD CONSTRAINT work_item_queue_name_item_key_key UNIQUE (queue_name, item_key);


--
-- Name: workflow_gate workflow_gate_pkey; Type: CONSTRAINT; Schema: wfc_scale; Owner: -
--

ALTER TABLE ONLY wfc_scale.workflow_gate
    ADD CONSTRAINT workflow_gate_pkey PRIMARY KEY (workflow_id);


--
-- Name: ix_execution_history_pointer; Type: INDEX; Schema: wfc_scale; Owner: -
--

CREATE INDEX ix_execution_history_pointer ON wfc_scale.execution_history USING btree (workflow_id, execution_pointer_id, history_id) WHERE (execution_pointer_id IS NOT NULL);


--
-- Name: ix_execution_history_work; Type: INDEX; Schema: wfc_scale; Owner: -
--

CREATE INDEX ix_execution_history_work ON wfc_scale.execution_history USING btree (work_item_id, history_id) WHERE (work_item_id IS NOT NULL);


--
-- Name: ix_execution_history_workflow; Type: INDEX; Schema: wfc_scale; Owner: -
--

CREATE INDEX ix_execution_history_workflow ON wfc_scale.execution_history USING btree (workflow_id, history_id);


--
-- Name: ix_gate_expiry; Type: INDEX; Schema: wfc_scale; Owner: -
--

CREATE INDEX ix_gate_expiry ON wfc_scale.workflow_gate USING btree (lease_until) WHERE (owner IS NOT NULL);


--
-- Name: ix_hub_attempt_workflow; Type: INDEX; Schema: wfc_scale; Owner: -
--

CREATE INDEX ix_hub_attempt_workflow ON wfc_scale.hub_task_attempt USING btree (workflow_id, step_index, claimed_at);


--
-- Name: ix_hub_constraint_resource; Type: INDEX; Schema: wfc_scale; Owner: -
--

CREATE INDEX ix_hub_constraint_resource ON wfc_scale.hub_task_constraint USING btree (resource_key, task_id);


--
-- Name: ix_hub_matching_owner_expiry; Type: INDEX; Schema: wfc_scale; Owner: -
--

CREATE INDEX ix_hub_matching_owner_expiry ON wfc_scale.hub_matching_owner USING btree (lease_until);


--
-- Name: ix_hub_native_event_lookup; Type: INDEX; Schema: wfc_scale; Owner: -
--

CREATE INDEX ix_hub_native_event_lookup ON wfc_scale.hub_native_event USING btree (hub_id, event_name, event_key, effective_at, id);


--
-- Name: ix_hub_native_inbox_pending; Type: INDEX; Schema: wfc_scale; Owner: -
--

CREATE INDEX ix_hub_native_inbox_pending ON wfc_scale.hub_native_inbox USING btree (workflow_id, id) WHERE (NOT consumed);


--
-- Name: ix_hub_native_subscription_event; Type: INDEX; Schema: wfc_scale; Owner: -
--

CREATE INDEX ix_hub_native_subscription_event ON wfc_scale.hub_native_subscription USING btree (event_name, event_key);


--
-- Name: ix_hub_task_active_workflow_lookup; Type: INDEX; Schema: wfc_scale; Owner: -
--

CREATE INDEX ix_hub_task_active_workflow_lookup ON wfc_scale.hub_task USING btree (workflow_id) WHERE ((state = ANY (ARRAY[0, 1])) AND (workflow_id IS NOT NULL));


--
-- Name: ix_hub_task_candidate_expired_bucket_deadline; Type: INDEX; Schema: wfc_scale; Owner: -
--

CREATE INDEX ix_hub_task_candidate_expired_bucket_deadline ON wfc_scale.hub_task USING btree (hub_id, ((partition_id % 64)), lease_until, sequence) WHERE (
CASE state
    WHEN 1 THEN true
    ELSE false
END AND (attempts < max_attempts) AND (admission = 1));


--
-- Name: INDEX ix_hub_task_candidate_expired_bucket_deadline; Type: COMMENT; Schema: wfc_scale; Owner: -
--

COMMENT ON INDEX wfc_scale.ix_hub_task_candidate_expired_bucket_deadline IS '037: bounded expired candidate pages';


--
-- Name: ix_hub_task_candidate_ready_bucket_due; Type: INDEX; Schema: wfc_scale; Owner: -
--

CREATE INDEX ix_hub_task_candidate_ready_bucket_due ON wfc_scale.hub_task USING btree (hub_id, ((partition_id % 64)), due_at, sequence) WHERE (
CASE state
    WHEN 0 THEN true
    ELSE false
END AND (attempts < max_attempts) AND (admission = 1));


--
-- Name: INDEX ix_hub_task_candidate_ready_bucket_due; Type: COMMENT; Schema: wfc_scale; Owner: -
--

COMMENT ON INDEX wfc_scale.ix_hub_task_candidate_ready_bucket_due IS '038: bounded ready-due candidate pages';


--
-- Name: ix_hub_task_candidate_ready_bucket_sequence; Type: INDEX; Schema: wfc_scale; Owner: -
--

CREATE INDEX ix_hub_task_candidate_ready_bucket_sequence ON wfc_scale.hub_task USING btree (hub_id, ((partition_id % 64)), sequence) WHERE ((state = 0) AND (attempts < max_attempts));


--
-- Name: ix_hub_task_claim_sequence; Type: INDEX; Schema: wfc_scale; Owner: -
--

CREATE INDEX ix_hub_task_claim_sequence ON wfc_scale.hub_task USING btree (sequence) WHERE ((state = ANY (ARRAY[0, 1])) AND (attempts < max_attempts));


--
-- Name: ix_hub_task_dead_workflow_step; Type: INDEX; Schema: wfc_scale; Owner: -
--

CREATE INDEX ix_hub_task_dead_workflow_step ON wfc_scale.hub_task USING btree (workflow_id) WHERE ((state = 3) AND (workflow_step IS NOT NULL));


--
-- Name: ix_hub_task_expired; Type: INDEX; Schema: wfc_scale; Owner: -
--

CREATE INDEX ix_hub_task_expired ON wfc_scale.hub_task USING btree (hub_id, lease_until, sequence) WHERE (state = 1);


--
-- Name: ix_hub_task_native_reconcile; Type: INDEX; Schema: wfc_scale; Owner: -
--

CREATE INDEX ix_hub_task_native_reconcile ON wfc_scale.hub_task USING btree (workflow_id) WHERE ((state = 3) AND (dispatch_key IS NOT NULL) AND (last_error IS DISTINCT FROM 'Native pointer cancelled'::text));


--
-- Name: ix_hub_task_ready; Type: INDEX; Schema: wfc_scale; Owner: -
--

CREATE INDEX ix_hub_task_ready ON wfc_scale.hub_task USING btree (hub_id, due_at, sequence) WHERE (state = 0);


--
-- Name: ix_hub_timer_due; Type: INDEX; Schema: wfc_scale; Owner: -
--

CREATE INDEX ix_hub_timer_due ON wfc_scale.hub_timer USING btree (due_at, partition_id, id) WHERE (state = 0);


--
-- Name: ix_hub_timer_workflow; Type: INDEX; Schema: wfc_scale; Owner: -
--

CREATE INDEX ix_hub_timer_workflow ON wfc_scale.hub_timer USING btree (workflow_id, state);


--
-- Name: ix_hub_workflow_event_trace; Type: INDEX; Schema: wfc_scale; Owner: -
--

CREATE INDEX ix_hub_workflow_event_trace ON wfc_scale.hub_workflow_event USING btree (workflow_id, occurred_at, id);


--
-- Name: ix_hub_workflow_history; Type: INDEX; Schema: wfc_scale; Owner: -
--

CREATE INDEX ix_hub_workflow_history ON wfc_scale.hub_workflow_history USING btree (workflow_id, occurred_at, step_index);


--
-- Name: ix_hub_workflow_native_reconcile; Type: INDEX; Schema: wfc_scale; Owner: -
--

CREATE INDEX ix_hub_workflow_native_reconcile ON wfc_scale.hub_workflow USING btree (id) INCLUDE (hub_id) WHERE ((execution_mode = 'native'::text) AND (native_status = ANY (ARRAY['Runnable'::text, 'Suspended'::text])));


--
-- Name: ix_hub_workflow_operations; Type: INDEX; Schema: wfc_scale; Owner: -
--

CREATE INDEX ix_hub_workflow_operations ON wfc_scale.hub_workflow USING btree (hub_id, partition_id, state, created_at);


--
-- Name: ix_hub_workflow_run; Type: INDEX; Schema: wfc_scale; Owner: -
--

CREATE INDEX ix_hub_workflow_run ON wfc_scale.hub_workflow USING btree (run_id, state, created_at) WHERE (run_id IS NOT NULL);


--
-- Name: ix_matching_partition_owner_expiry; Type: INDEX; Schema: wfc_scale; Owner: -
--

CREATE INDEX ix_matching_partition_owner_expiry ON wfc_scale.hub_matching_partition_owner USING btree (lease_until);


--
-- Name: ix_signal_unprocessed; Type: INDEX; Schema: wfc_scale; Owner: -
--

CREATE INDEX ix_signal_unprocessed ON wfc_scale.signal_event USING btree (event_name, event_key, effective_at, id) WHERE (processed = false);


--
-- Name: ix_work_expired; Type: INDEX; Schema: wfc_scale; Owner: -
--

CREATE INDEX ix_work_expired ON wfc_scale.work_item USING btree (queue_name, lease_until, id) WHERE (state = 1);


--
-- Name: ix_work_ready; Type: INDEX; Schema: wfc_scale; Owner: -
--

CREATE INDEX ix_work_ready ON wfc_scale.work_item USING btree (queue_name, due_at, id) WHERE (state = 0);


--
-- Name: ux_hub_native_dispatch; Type: INDEX; Schema: wfc_scale; Owner: -
--

CREATE UNIQUE INDEX ux_hub_native_dispatch ON wfc_scale.hub_task USING btree (workflow_id, dispatch_key) WHERE (dispatch_key IS NOT NULL);


--
-- Name: ux_hub_native_work; Type: INDEX; Schema: wfc_scale; Owner: -
--

CREATE UNIQUE INDEX ux_hub_native_work ON wfc_scale.hub_task USING btree (workflow_id) WHERE ((task_type = '__native_workflow__'::text) AND (state = ANY (ARRAY[0, 1])));


--
-- Name: ux_hub_task_request; Type: INDEX; Schema: wfc_scale; Owner: -
--

CREATE UNIQUE INDEX ux_hub_task_request ON wfc_scale.hub_task USING btree (hub_id, request_key) WHERE (request_key IS NOT NULL);


--
-- Name: ux_hub_task_workflow_step; Type: INDEX; Schema: wfc_scale; Owner: -
--

CREATE UNIQUE INDEX ux_hub_task_workflow_step ON wfc_scale.hub_task USING btree (workflow_id, workflow_step) WHERE ((workflow_id IS NOT NULL) AND (workflow_step IS NOT NULL));


--
-- Name: ux_hub_workflow_idempotency; Type: INDEX; Schema: wfc_scale; Owner: -
--

CREATE UNIQUE INDEX ux_hub_workflow_idempotency ON wfc_scale.hub_workflow USING btree (hub_id, idempotency_key) WHERE (idempotency_key IS NOT NULL);


--
-- Name: hub_task_constraint hub_guard_unconstrained_admission; Type: TRIGGER; Schema: wfc_scale; Owner: -
--

CREATE TRIGGER hub_guard_unconstrained_admission BEFORE INSERT OR UPDATE OF task_id ON wfc_scale.hub_task_constraint FOR EACH ROW EXECUTE FUNCTION wfc_scale.hub_guard_unconstrained_admission();


--
-- Name: hub_task trg_hub_work_ready_signal_insert; Type: TRIGGER; Schema: wfc_scale; Owner: -
--

CREATE TRIGGER trg_hub_work_ready_signal_insert AFTER INSERT ON wfc_scale.hub_task REFERENCING NEW TABLE AS hub_inserted FOR EACH STATEMENT EXECUTE FUNCTION wfc_scale.hub_signal_ready_insert();


--
-- Name: hub_task trg_hub_work_ready_signal_update; Type: TRIGGER; Schema: wfc_scale; Owner: -
--

CREATE TRIGGER trg_hub_work_ready_signal_update AFTER UPDATE ON wfc_scale.hub_task REFERENCING OLD TABLE AS hub_previous NEW TABLE AS hub_updated FOR EACH STATEMENT EXECUTE FUNCTION wfc_scale.hub_signal_ready_update();


--
-- Name: hub_matching_partition_owner hub_matching_partition_owner_hub_id_fkey; Type: FK CONSTRAINT; Schema: wfc_scale; Owner: -
--

ALTER TABLE ONLY wfc_scale.hub_matching_partition_owner
    ADD CONSTRAINT hub_matching_partition_owner_hub_id_fkey FOREIGN KEY (hub_id) REFERENCES wfc_scale.hub_matching_partition_config(hub_id);


--
-- Name: hub_native_inbox hub_native_inbox_workflow_id_fkey; Type: FK CONSTRAINT; Schema: wfc_scale; Owner: -
--

ALTER TABLE ONLY wfc_scale.hub_native_inbox
    ADD CONSTRAINT hub_native_inbox_workflow_id_fkey FOREIGN KEY (workflow_id) REFERENCES wfc_scale.hub_workflow(id);


--
-- Name: hub_native_status_request hub_native_status_request_workflow_id_fkey; Type: FK CONSTRAINT; Schema: wfc_scale; Owner: -
--

ALTER TABLE ONLY wfc_scale.hub_native_status_request
    ADD CONSTRAINT hub_native_status_request_workflow_id_fkey FOREIGN KEY (workflow_id) REFERENCES wfc_scale.hub_workflow(id);


--
-- Name: hub_native_subscription hub_native_subscription_workflow_id_fkey; Type: FK CONSTRAINT; Schema: wfc_scale; Owner: -
--

ALTER TABLE ONLY wfc_scale.hub_native_subscription
    ADD CONSTRAINT hub_native_subscription_workflow_id_fkey FOREIGN KEY (workflow_id) REFERENCES wfc_scale.hub_workflow(id);


--
-- Name: hub_task_attempt hub_task_attempt_task_id_fkey; Type: FK CONSTRAINT; Schema: wfc_scale; Owner: -
--

ALTER TABLE ONLY wfc_scale.hub_task_attempt
    ADD CONSTRAINT hub_task_attempt_task_id_fkey FOREIGN KEY (task_id) REFERENCES wfc_scale.hub_task(id) ON DELETE CASCADE;


--
-- Name: hub_task_attempt hub_task_attempt_workflow_id_fkey; Type: FK CONSTRAINT; Schema: wfc_scale; Owner: -
--

ALTER TABLE ONLY wfc_scale.hub_task_attempt
    ADD CONSTRAINT hub_task_attempt_workflow_id_fkey FOREIGN KEY (workflow_id) REFERENCES wfc_scale.hub_workflow(id);


--
-- Name: hub_task_constraint hub_task_constraint_resource_key_fkey; Type: FK CONSTRAINT; Schema: wfc_scale; Owner: -
--

ALTER TABLE ONLY wfc_scale.hub_task_constraint
    ADD CONSTRAINT hub_task_constraint_resource_key_fkey FOREIGN KEY (resource_key) REFERENCES wfc_scale.hub_resource(resource_key);


--
-- Name: hub_task_constraint hub_task_constraint_task_id_fkey; Type: FK CONSTRAINT; Schema: wfc_scale; Owner: -
--

ALTER TABLE ONLY wfc_scale.hub_task_constraint
    ADD CONSTRAINT hub_task_constraint_task_id_fkey FOREIGN KEY (task_id) REFERENCES wfc_scale.hub_task(id) ON DELETE CASCADE;


--
-- Name: hub_timer hub_timer_workflow_id_fkey; Type: FK CONSTRAINT; Schema: wfc_scale; Owner: -
--

ALTER TABLE ONLY wfc_scale.hub_timer
    ADD CONSTRAINT hub_timer_workflow_id_fkey FOREIGN KEY (workflow_id) REFERENCES wfc_scale.hub_workflow(id);


--
-- Name: hub_workflow_event hub_workflow_event_workflow_id_fkey; Type: FK CONSTRAINT; Schema: wfc_scale; Owner: -
--

ALTER TABLE ONLY wfc_scale.hub_workflow_event
    ADD CONSTRAINT hub_workflow_event_workflow_id_fkey FOREIGN KEY (workflow_id) REFERENCES wfc_scale.hub_workflow(id);


--
-- Name: hub_workflow_history hub_workflow_history_task_id_fkey; Type: FK CONSTRAINT; Schema: wfc_scale; Owner: -
--

ALTER TABLE ONLY wfc_scale.hub_workflow_history
    ADD CONSTRAINT hub_workflow_history_task_id_fkey FOREIGN KEY (task_id) REFERENCES wfc_scale.hub_task(id);


--
-- Name: hub_workflow_history hub_workflow_history_workflow_id_fkey; Type: FK CONSTRAINT; Schema: wfc_scale; Owner: -
--

ALTER TABLE ONLY wfc_scale.hub_workflow_history
    ADD CONSTRAINT hub_workflow_history_workflow_id_fkey FOREIGN KEY (workflow_id) REFERENCES wfc_scale.hub_workflow(id);


--
-- Name: signal_delivery signal_delivery_event_id_fkey; Type: FK CONSTRAINT; Schema: wfc_scale; Owner: -
--

ALTER TABLE ONLY wfc_scale.signal_delivery
    ADD CONSTRAINT signal_delivery_event_id_fkey FOREIGN KEY (event_id) REFERENCES wfc_scale.signal_event(id) ON DELETE CASCADE;


--
-- PostgreSQL database dump complete
--


