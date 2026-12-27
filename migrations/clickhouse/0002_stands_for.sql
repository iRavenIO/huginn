-- How many refused calls one row is for. 0 is the row of a call that held an amount, or was served.
ALTER TABLE {huginn}.usage ADD COLUMN IF NOT EXISTS stands_for UInt32 DEFAULT 0;
