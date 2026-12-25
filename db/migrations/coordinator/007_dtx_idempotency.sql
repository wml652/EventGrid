ALTER TABLE dtx_log
    ADD COLUMN IF NOT EXISTS idempotency_key text,
    ADD COLUMN IF NOT EXISTS tags_moved integer NOT NULL DEFAULT 0;

CREATE UNIQUE INDEX IF NOT EXISTS dtx_log_idempotency_key_uidx
    ON dtx_log (idempotency_key)
    WHERE idempotency_key IS NOT NULL;
