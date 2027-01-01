-- The counter of the run that a call was held against, and the ceiling of that run in credits. Empty and 0 on a call
-- without one. After the cache was emptied the meter makes the counters of the runs again from these two.
ALTER TABLE {huginn}.usage ADD COLUMN IF NOT EXISTS run String DEFAULT '', ADD COLUMN IF NOT EXISTS run_ceiling UInt64 DEFAULT 0;
