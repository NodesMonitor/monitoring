CREATE TABLE configuration (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    revision bytea NOT NULL CHECK (octet_length(revision)=32),
    snapshot bytea NOT NULL
);
