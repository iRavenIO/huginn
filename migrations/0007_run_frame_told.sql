-- What the ledger was told of a run: when that it reached its ceiling, and with which last call what it used. 0 is not yet.
ALTER TABLE huginn_run_frame ADD COLUMN reached_at INTEGER NOT NULL DEFAULT 0;
ALTER TABLE huginn_run_frame ADD COLUMN used_at INTEGER NOT NULL DEFAULT 0;
