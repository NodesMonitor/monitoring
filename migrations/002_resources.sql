ALTER TABLE samples
    ADD COLUMN swap_used_bytes bigint,
    ADD COLUMN swap_total_bytes bigint,
    ADD COLUMN load_average double precision[],
    ADD COLUMN system_info jsonb,
    ADD COLUMN interfaces jsonb,
    ADD COLUMN disks jsonb,
    ADD COLUMN agent_usage jsonb;
