-- How far a job is, so that every step of its end can be repeated by any copy (31-huginn-build.md section 12).
ALTER TABLE huginn_job ADD COLUMN step TEXT NOT NULL DEFAULT 'done';
ALTER TABLE huginn_job ADD COLUMN cancel INTEGER NOT NULL DEFAULT 0;
ALTER TABLE huginn_job ADD COLUMN claim INTEGER NOT NULL DEFAULT 0;
ALTER TABLE huginn_job ADD COLUMN cost INTEGER NOT NULL DEFAULT 0;
ALTER TABLE huginn_job ADD COLUMN plan TEXT NOT NULL DEFAULT '';
ALTER TABLE huginn_job ADD COLUMN record TEXT NOT NULL DEFAULT '';
CREATE INDEX huginn_job_step ON huginn_job (tenant_id, step, next_poll_at);
CREATE INDEX huginn_job_owner ON huginn_job (tenant_id, user, key, created_at);
