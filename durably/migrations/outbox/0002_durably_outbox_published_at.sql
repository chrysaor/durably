ALTER TABLE durably_outbox ADD COLUMN published_at timestamptz NOT NULL DEFAULT now();
