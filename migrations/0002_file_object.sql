-- Where the object of a ready file is: each completion writes a path of its own, so that no later write reaches it.
ALTER TABLE huginn_file ADD COLUMN object TEXT NOT NULL DEFAULT '';
CREATE INDEX huginn_file_owner ON huginn_file (tenant_id, owner_user, owner_key, state);
CREATE INDEX huginn_file_expires ON huginn_file (tenant_id, expires_at);
