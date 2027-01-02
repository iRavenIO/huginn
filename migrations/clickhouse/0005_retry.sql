-- What a refused call was told of sending it again: no, yes or after. Empty for a call that was answered.
ALTER TABLE {huginn}.usage ADD COLUMN IF NOT EXISTS retry LowCardinality(String) DEFAULT '';
