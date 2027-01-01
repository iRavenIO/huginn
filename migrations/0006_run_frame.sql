-- What the service that began a run has fixed for it: the ceiling in credits, 0 for none, and the routes that its calls may
-- take, as a list of patterns. id is the id of the run's counter: two services may each have a run of the same name.
CREATE TABLE huginn_run_frame (id TEXT PRIMARY KEY, service TEXT NOT NULL, run TEXT NOT NULL, credits INTEGER NOT NULL DEFAULT 0,
  only_routes TEXT NOT NULL DEFAULT '[]', made_by TEXT NOT NULL, tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL,
  last_call_at INTEGER NOT NULL) STRICT;
CREATE INDEX huginn_run_frame_run ON huginn_run_frame (tenant_id, run);
CREATE INDEX huginn_run_frame_last ON huginn_run_frame (tenant_id, last_call_at);
