CREATE TABLE producer_state (
    symbol             text PRIMARY KEY,
    last_contiguous_id bigint NOT NULL,
    updated_at         timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE gaps (
    gap_id      bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    symbol      text NOT NULL,
    from_id     bigint NOT NULL,
    to_id       bigint NOT NULL,
    reason      text NOT NULL CHECK (reason IN ('startup', 'disconnect', 'skipped')),
    status      text NOT NULL DEFAULT 'open' CHECK (status IN ('open', 'repaired')),
    detected_at timestamptz NOT NULL,
    repaired_at timestamptz,
    CHECK (from_id <= to_id),
    CHECK ((status = 'repaired') = (repaired_at IS NOT NULL)),
    -- Lets a write be retried safely when its first outcome is unknown.
    UNIQUE (symbol, from_id, to_id, detected_at)
);

CREATE INDEX gaps_open ON gaps (symbol, from_id) WHERE status = 'open';
