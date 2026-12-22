-- Disjoint storage tiers. Rates use bytes / elapsed seconds, gauges use sum / count.
CREATE TABLE metric_rollups (
    node_id uuid NOT NULL,
    measured_at timestamptz NOT NULL,
    minutes smallint NOT NULL CHECK (minutes IN (5,15,60)),
    metric text NOT NULL,
    resource text NOT NULL,
    low double precision NOT NULL,
    high double precision NOT NULL,
    numerator double precision NOT NULL,
    weight double precision NOT NULL CHECK (weight > 0),
    observations bigint NOT NULL CHECK (observations > 0),
    PRIMARY KEY (node_id, minutes, measured_at, metric, resource)
);
SELECT create_hypertable('monitoring.metric_rollups','measured_at',chunk_time_interval => interval '7 days');
CREATE INDEX rollups_by_tier ON metric_rollups(minutes, measured_at);
ALTER TABLE receipts ADD COLUMN accepted_at timestamptz NOT NULL DEFAULT now();
CREATE INDEX receipts_by_time ON receipts(accepted_at);

-- A packet marker also accounts for heartbeats with no successful collectors.
CREATE VIEW history_values AS
SELECT node_id, measured_at, 0::smallint AS minutes, v.metric, v.resource,
       v.amount / v.weight AS low, v.amount / v.weight AS high,
       v.amount AS numerator, v.weight, 1::bigint AS observations
FROM samples s CROSS JOIN LATERAL (
    SELECT metric, '' AS resource, amount, 1::float8 AS weight FROM (VALUES
        ('packet',1::float8),
        ('cpu',s.cpu_percent),
        ('ram',100::float8*s.ram_used_bytes/nullif(s.ram_total_bytes,0)),
        ('swap',100::float8*s.swap_used_bytes/nullif(s.swap_total_bytes,0)),
        ('load1',s.load_average[1]), ('load5',s.load_average[2]), ('load15',s.load_average[3]),
        ('agent_cpu',(s.agent_usage->>'cpu_percent')::float8),
        ('agent_rss',(s.agent_usage->>'rss_bytes')::float8)
    ) AS gauges(metric,amount)
    UNION ALL
    SELECT 'disk',fs->>'mount',100::float8*(fs->>'used_bytes')::float8/nullif((fs->>'total_bytes')::float8,0),1
    FROM jsonb_array_elements(s.disks->'filesystems') fs
    UNION ALL
    SELECT metric, name, delta::float8, (c->>'elapsed_ms')::float8/1000
    FROM (
        SELECT 'rx' AS incoming, 'tx' AS outgoing, nic->>'name' AS name, nic->'traffic' AS c
        FROM jsonb_array_elements(s.interfaces) nic
        UNION ALL
        SELECT 'read','write',dev->>'name',dev->'io' FROM jsonb_array_elements(s.disks->'devices') dev
        UNION ALL
        SELECT 'agent_rx','agent_tx','',s.agent_usage->'traffic'
    ) counters CROSS JOIN LATERAL (VALUES
        (incoming,c->>'input_delta_bytes'), (outgoing,c->>'output_delta_bytes')
    ) rates(metric,delta)
) v
WHERE v.amount IS NOT NULL AND v.weight > 0
UNION ALL
SELECT node_id, measured_at, minutes, metric, resource, low, high, numerator, weight, observations
FROM metric_rollups;
