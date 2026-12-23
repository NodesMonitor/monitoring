CREATE TABLE active_rules (
    node_id uuid NOT NULL,
    source text NOT NULL CHECK (source IN ('cpu','ram','disk')),
    threshold int NOT NULL,
    hold_minutes int NOT NULL,
    revision uuid NOT NULL,
    resources jsonb NOT NULL DEFAULT '{}',
    PRIMARY KEY (node_id,source)
);
ALTER TABLE event_outbox ADD COLUMN reading double precision,
    ADD COLUMN threshold int, ADD COLUMN hold_minutes int;
