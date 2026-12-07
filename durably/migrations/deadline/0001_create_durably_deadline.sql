CREATE TABLE durably_deadline (
    id uuid PRIMARY KEY,
    kind text NOT NULL,
    payload jsonb NOT NULL,
    due_at timestamptz NOT NULL,
    attempts integer NOT NULL DEFAULT 0,
    lease_token uuid,
    lease_until timestamptz,
    last_error text,
    failed_at timestamptz
);

CREATE INDEX durably_deadline_due ON durably_deadline (due_at) WHERE failed_at IS NULL;
