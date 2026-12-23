CREATE TABLE observer_clock (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    checked_at timestamptz NOT NULL
);
CREATE TABLE observations (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    node_id uuid NOT NULL,
    source text NOT NULL CHECK (source IN ('heartbeat','tcp')),
    target text NOT NULL,
    status text NOT NULL CHECK (status IN ('online','unstable','offline','unknown','disabled')),
    since timestamptz NOT NULL,
    detected_at timestamptz NOT NULL,
    incident_id uuid,
    current_state boolean NOT NULL DEFAULT true
);
CREATE UNIQUE INDEX current_observation ON observations(node_id,source) WHERE current_state;
CREATE INDEX observation_history ON observations(node_id,source,detected_at DESC,id DESC);

CREATE TABLE event_outbox (
    seq bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id uuid UNIQUE NOT NULL DEFAULT gen_random_uuid(),
    incident_id uuid NOT NULL,
    node_id uuid NOT NULL,
    source text NOT NULL,
    target text NOT NULL,
    action text NOT NULL,
    effective timestamptz NOT NULL,
    detected timestamptz NOT NULL,
    retry_at timestamptz NOT NULL DEFAULT '-infinity'
);
CREATE INDEX event_order ON event_outbox(node_id,source,seq);
