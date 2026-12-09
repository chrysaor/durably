ALTER TABLE outlast_outbox ADD COLUMN published_at timestamptz NOT NULL DEFAULT now();
