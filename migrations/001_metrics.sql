CREATE TABLE IF NOT EXISTS samples (
    node_id uuid NOT NULL,
    session_id text NOT NULL,
    sequence bigint NOT NULL,
    measured_at timestamptz NOT NULL,
    received_at timestamptz NOT NULL,
    cpu_percent double precision,
    ram_used_bytes bigint,
    ram_total_bytes bigint,
    uptime_seconds bigint,
    agent_version text NOT NULL,
    helper_version text NOT NULL,
    historical boolean NOT NULL
);
SELECT create_hypertable('monitoring.samples','measured_at', if_not_exists => true);
CREATE INDEX IF NOT EXISTS samples_by_node ON samples (node_id, measured_at DESC);
CREATE TABLE IF NOT EXISTS receipts (
    node_id uuid NOT NULL,
    session_id text NOT NULL,
    sequence bigint NOT NULL,
    PRIMARY KEY (node_id, session_id, sequence)
);
CREATE TABLE IF NOT EXISTS latest (
    node_id uuid PRIMARY KEY,
    received_at timestamptz NOT NULL,
    sample jsonb NOT NULL
);
