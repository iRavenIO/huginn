-- The Idempotency-Key a job was started under and the request that came with it, both hashed. Both are null on a
-- job that was started without one.
ALTER TABLE huginn_job ADD COLUMN repeat_key TEXT;
ALTER TABLE huginn_job ADD COLUMN repeat_sum TEXT;
CREATE UNIQUE INDEX huginn_job_repeat ON huginn_job (tenant_id, user, key, repeat_key) WHERE repeat_key IS NOT NULL;
