-- The tables of Huginn (31-huginn-build.md section 2). Every table carries the tenant, when a row was made and
-- last written, and by whom. A table changed with PATCH also carries the version of the row.

CREATE TABLE huginn_provider (id TEXT PRIMARY KEY, driver TEXT NOT NULL, name TEXT NOT NULL UNIQUE, base_url TEXT NOT NULL,
  secret_sealed TEXT NOT NULL, options TEXT NOT NULL DEFAULT '{}', rpm INTEGER, tpm INTEGER,
  budget_credits INTEGER, budget_window TEXT CHECK (budget_window IN ('day','week','month')), enabled INTEGER NOT NULL DEFAULT 1,
  tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, updated_by TEXT NOT NULL,
  version INTEGER NOT NULL DEFAULT 1) STRICT;

CREATE TABLE huginn_model (id TEXT PRIMARY KEY, slug TEXT NOT NULL UNIQUE, doors TEXT NOT NULL, context_tokens INTEGER NOT NULL,
  output_tokens INTEGER NOT NULL, policy TEXT NOT NULL DEFAULT 'priority', retries INTEGER NOT NULL DEFAULT 1 CHECK (retries BETWEEN 0 AND 5),
  weights_version INTEGER NOT NULL DEFAULT 1, enabled INTEGER NOT NULL DEFAULT 1,
  tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, updated_by TEXT NOT NULL,
  version INTEGER NOT NULL DEFAULT 1) STRICT;

CREATE TABLE huginn_route (id TEXT PRIMARY KEY, model_id TEXT NOT NULL, provider_id TEXT NOT NULL, upstream_model TEXT NOT NULL,
  priority INTEGER NOT NULL DEFAULT 100, weight INTEGER NOT NULL DEFAULT 100 CHECK (weight BETWEEN 0 AND 100),
  enabled INTEGER NOT NULL DEFAULT 1,
  tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, updated_by TEXT NOT NULL,
  version INTEGER NOT NULL DEFAULT 1, UNIQUE (model_id, provider_id, upstream_model)) STRICT;

-- A price is never changed, only added, so it has no version of its own.
CREATE TABLE huginn_price (id TEXT PRIMARY KEY, provider_id TEXT NOT NULL, upstream_model TEXT NOT NULL, unit TEXT NOT NULL,
  credits INTEGER NOT NULL, per INTEGER NOT NULL CHECK (per > 0), tier_from INTEGER NOT NULL DEFAULT 0, valid_from INTEGER NOT NULL,
  tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, updated_by TEXT NOT NULL,
  UNIQUE (provider_id, upstream_model, unit, tier_from, valid_from)) STRICT;

CREATE TABLE huginn_name (id TEXT PRIMARY KEY, name TEXT NOT NULL UNIQUE, policy TEXT NOT NULL DEFAULT 'priority',
  visible_to TEXT NOT NULL DEFAULT '"all"', cache_enabled INTEGER NOT NULL DEFAULT 0, cache_ttl_seconds INTEGER NOT NULL DEFAULT 3600,
  cache_scope TEXT NOT NULL DEFAULT 'user' CHECK (cache_scope IN ('user','shared')),
  weights_version INTEGER NOT NULL DEFAULT 1, enabled INTEGER NOT NULL DEFAULT 1,
  tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, updated_by TEXT NOT NULL,
  version INTEGER NOT NULL DEFAULT 1) STRICT;

CREATE TABLE huginn_name_model (name_id TEXT NOT NULL, model_id TEXT NOT NULL, priority INTEGER NOT NULL DEFAULT 100,
  weight INTEGER NOT NULL DEFAULT 100,
  tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, updated_by TEXT NOT NULL,
  PRIMARY KEY (name_id, model_id)) STRICT;

CREATE TABLE huginn_rule (id TEXT PRIMARY KEY, position INTEGER NOT NULL UNIQUE, title TEXT NOT NULL,
  "when" TEXT NOT NULL, "then" TEXT NOT NULL, enabled INTEGER NOT NULL DEFAULT 1,
  tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, updated_by TEXT NOT NULL,
  version INTEGER NOT NULL DEFAULT 1) STRICT;

CREATE TABLE huginn_guard (id TEXT PRIMARY KEY, position INTEGER NOT NULL UNIQUE, title TEXT NOT NULL,
  kind TEXT NOT NULL CHECK (kind IN ('pattern','model')), stage TEXT NOT NULL CHECK (stage IN ('input','output')),
  action TEXT NOT NULL CHECK (action IN ('mask','refuse','flag')), config TEXT NOT NULL,
  stream_mode TEXT NOT NULL DEFAULT 'hold' CHECK (stream_mode IN ('hold','chunk')), names TEXT NOT NULL DEFAULT '[]',
  on_error TEXT NOT NULL DEFAULT 'refuse' CHECK (on_error IN ('allow','refuse')), enabled INTEGER NOT NULL DEFAULT 1,
  tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, updated_by TEXT NOT NULL,
  version INTEGER NOT NULL DEFAULT 1) STRICT;

CREATE TABLE huginn_ceiling (id TEXT PRIMARY KEY,
  subject_kind TEXT NOT NULL CHECK (subject_kind IN ('installation','group','user','user_default','key','key_default')),
  subject_id TEXT NOT NULL DEFAULT '', "window" TEXT NOT NULL CHECK ("window" IN ('day','week','month')),
  limit_credits INTEGER NOT NULL, warn_percent INTEGER NOT NULL DEFAULT 80, enabled INTEGER NOT NULL DEFAULT 1,
  tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, updated_by TEXT NOT NULL,
  version INTEGER NOT NULL DEFAULT 1, UNIQUE (subject_kind, subject_id, "window")) STRICT;

CREATE TABLE huginn_limit (id TEXT PRIMARY KEY, subject_kind TEXT NOT NULL, subject_id TEXT NOT NULL DEFAULT '',
  rpm INTEGER, tpm INTEGER, concurrent INTEGER,
  tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, updated_by TEXT NOT NULL,
  version INTEGER NOT NULL DEFAULT 1, UNIQUE (subject_kind, subject_id)) STRICT;

CREATE TABLE huginn_catalogue_version (id INTEGER PRIMARY KEY CHECK (id = 1), version INTEGER NOT NULL,
  tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, updated_by TEXT NOT NULL) STRICT;
-- The one row that every write of the catalogue raises.
INSERT INTO huginn_catalogue_version (id, version, tenant_id, created_at, updated_at, updated_by)
  VALUES (1, 0, '{tenant}', CAST(unixepoch('subsec') * 1000 AS INTEGER), CAST(unixepoch('subsec') * 1000 AS INTEGER), 'migrate');

CREATE TABLE huginn_job (id TEXT PRIMARY KEY, user TEXT, key TEXT, name TEXT NOT NULL, model TEXT NOT NULL, provider TEXT NOT NULL,
  route TEXT NOT NULL, kind TEXT NOT NULL, upstream_id TEXT, state TEXT NOT NULL, hold TEXT, hold_credits INTEGER NOT NULL DEFAULT 0,
  result_file TEXT, error_code TEXT, next_poll_at INTEGER, polls INTEGER NOT NULL DEFAULT 0, finished_at INTEGER, expires_at INTEGER NOT NULL,
  tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, updated_by TEXT NOT NULL) STRICT;
CREATE INDEX huginn_job_poll ON huginn_job (state, next_poll_at);

CREATE TABLE huginn_file (id TEXT PRIMARY KEY, owner_user TEXT, owner_key TEXT, purpose TEXT NOT NULL, media_type TEXT NOT NULL,
  bytes INTEGER NOT NULL DEFAULT 0, state TEXT NOT NULL CHECK (state IN ('pending','ready')), expires_at INTEGER NOT NULL,
  tenant_id TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, updated_by TEXT NOT NULL) STRICT;
