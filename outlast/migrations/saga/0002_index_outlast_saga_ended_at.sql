CREATE INDEX outlast_saga_ended_at ON outlast_saga (kind, ended_at) WHERE ended_at IS NOT NULL;
