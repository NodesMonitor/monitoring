-- Keep the existing rollup branch. Only raw packets need additional gauges.
ALTER VIEW history_values RENAME TO history_base;
CREATE VIEW history_values AS
SELECT * FROM history_base
UNION ALL
SELECT node_id, measured_at, 0::smallint, v.metric, ''::text,
       v.amount, v.amount, v.amount, 1::float8, 1::bigint
FROM samples s CROSS JOIN LATERAL (VALUES
    ('buffer_bytes',(s.agent_usage->>'buffer_bytes')::float8),
    ('buffer_samples',(s.agent_usage->>'buffer_samples')::float8)
) v(metric,amount)
WHERE v.amount IS NOT NULL AND (s.agent_usage->>'buffer_writable') IS DISTINCT FROM 'false';
