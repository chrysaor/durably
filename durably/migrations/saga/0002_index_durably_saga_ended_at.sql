CREATE INDEX durably_saga_ended_at ON durably_saga (kind, ended_at) WHERE ended_at IS NOT NULL;
