-- The cell that refused a call for a ceiling: "<subject kind>:<id>:<window>"; empty on every other row.
ALTER TABLE {huginn}.usage ADD COLUMN IF NOT EXISTS refused_by String DEFAULT '';
