CREATE TABLE outlast_event (
    position bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    transaction_id bigint NOT NULL DEFAULT pg_current_xact_id()::text::bigint,
    stream_kind text NOT NULL,
    stream_id text NOT NULL,
    version bigint NOT NULL CHECK (version >= 1),
    event_id uuid NOT NULL,
    event_type text NOT NULL,
    payload jsonb NOT NULL,
    metadata jsonb NOT NULL,
    recorded_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT outlast_event_stream_version UNIQUE (stream_kind, stream_id, version),
    CONSTRAINT outlast_event_event_id UNIQUE (event_id)
);
CREATE INDEX outlast_event_transaction_position ON outlast_event (transaction_id, position);
