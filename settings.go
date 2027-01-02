// Package huginn holds what the product declares at its root: its settings and its migrations.
package huginn

import (
	"embed"

	"github.com/iRavenIO/odin/pkg/settings"
	"github.com/iRavenIO/vor/tell"
)

// Migrations is here because an embedded folder must lie below the file that embeds it. The text {tenant} in
// a migration for rqlite stands for the installation's tenant and is replaced before the migration runs.
//
//go:embed migrations/*.sql migrations/clickhouse/*.sql
var Migrations embed.FS

// Settings declares the settings of Huginn. An admin may write each of them.
func Settings() *settings.Set {
	number := func(name string, def int, low, high float64) settings.Def {
		return settings.Def{Name: name, Type: "number", Default: def, Min: &low, Max: &high, WriteRole: "admin"}
	}
	return settings.Declare("huginn", []settings.Def{
		{Name: "huginn.meter.timezone", Type: "text", Default: "UTC", Format: "timezone", WriteRole: "admin"},
		number("huginn.meter.default_output_tokens", 1024, 16, 65536),
		{Name: "huginn.names.model_slugs", Type: "bool", Default: true, WriteRole: "admin"},
		number("huginn.call.timeout_first_byte_seconds", 60, 5, 600),
		number("huginn.call.timeout_seconds", 600, 30, 3600),
		number("huginn.call.max_body_mb", 20, 1, 100),
		number("huginn.guards.chunk_chars", 2000, 200, 20000),
		number("huginn.files.keep_days", 30, 1, 365),
		number("huginn.files.max_mb", 512, 1, 5120),
		number("huginn.files.max_open_uploads", 100, 1, 10000),
		number("huginn.files.max_total_mb", 10240, 1, 10485760),
		number("huginn.jobs.expire_days", 7, 1, 30),
		// How many records may wait for the ledger before an act that needs one is refused.
		number("huginn.ledger.waiting", tell.Most, 1000, 1_000_000),
		number("huginn.jobs.max_result_mb", 512, 1, 5120),
		number("huginn.usage.keep_days", 730, 30, 3650),
	}).
		// The record of usage lives in the trace store. The network's switch says whether a provider may stand at a
		// private address. The files of a call that the gateway traces live in the object store.
		Needs("trace_store", "network", "object_store")
}
