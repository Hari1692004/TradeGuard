CREATE TABLE batches (
    run_id       uuid NOT NULL,
    batch_id     bigint NOT NULL,
    read         bigint NOT NULL,
    inserted     bigint NOT NULL CHECK (inserted >= 0),
    duplicate    bigint NOT NULL CHECK (duplicate >= 0),
    rejected     bigint NOT NULL CHECK (rejected >= 0),
    committed_at timestamptz NOT NULL,
    PRIMARY KEY (run_id, batch_id),
    CHECK (read = inserted + duplicate + rejected)
);

CREATE INDEX batches_committed_at ON batches (committed_at);
