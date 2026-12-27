-- The record of usage, one row for each call (31-huginn-build.md section 2). Sums are read with FINAL.
CREATE TABLE IF NOT EXISTS {huginn}.usage (
  call String, at DateTime64(3,'UTC'), tenant String, user String, groups Array(String), key String, client String,
  caller LowCardinality(String), name LowCardinality(String), model LowCardinality(String), provider LowCardinality(String),
  route String, door LowCardinality(String), rule String, policy LowCardinality(String), tries UInt8, cached UInt8,
  estimated UInt8, status LowCardinality(String), error_code LowCardinality(String), duration_ms UInt32, first_byte_ms UInt32,
  input_token UInt64, cached_input_token UInt64, cache_write_token UInt64, output_token UInt64, reasoning_token UInt64,
  image UInt32, audio_second Float32, video_second Float32, character UInt64, request UInt32,
  credits UInt64, guard_credits UInt64, saved_credits UInt64, tags Map(String,String), job String
) ENGINE = ReplacingMergeTree ORDER BY (toDate(at), call) TTL toDateTime(at) + INTERVAL 730 DAY;
