CREATE TABLE outlast_projection (
    name text PRIMARY KEY,
    transaction_id bigint NOT NULL DEFAULT 0,
    position bigint NOT NULL DEFAULT 0,
    applied bigint NOT NULL DEFAULT 0,
    failures bigint NOT NULL DEFAULT 0,
    failed_event uuid,
    last_error text,
    failed_at timestamptz,
    lease_token uuid,
    lease_until timestamptz,
    updated_at timestamptz NOT NULL DEFAULT now()
);
