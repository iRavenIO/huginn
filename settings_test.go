package huginn

import (
	"testing"

	"github.com/iRavenIO/odin/pkg/settings"
	"github.com/stretchr/testify/require"
)

// The table of the settings, written out here and not read from the code.
func TestSettings_MatchSpec(t *testing.T) {
	n := func(v float64) *float64 { return &v }
	want := map[string]settings.Def{}
	add := func(name, kind string, def any, low, high *float64) {
		want[name] = settings.Def{Name: name, Type: kind, Default: def, Min: low, Max: high, WriteRole: "admin"}
	}
	add("huginn.meter.timezone", "text", "UTC", nil, nil)
	add("huginn.meter.default_output_tokens", "number", 1024, n(16), n(65536))
	add("huginn.names.model_slugs", "bool", true, nil, nil)
	add("huginn.call.timeout_first_byte_seconds", "number", 60, n(5), n(600))
	add("huginn.call.timeout_seconds", "number", 600, n(30), n(3600))
	add("huginn.call.max_body_mb", "number", 20, n(1), n(100))
	add("huginn.guards.chunk_chars", "number", 2000, n(200), n(20000))
	add("huginn.files.keep_days", "number", 30, n(1), n(365))
	add("huginn.files.max_mb", "number", 512, n(1), n(5120))
	add("huginn.files.max_open_uploads", "number", 100, n(1), n(10000))
	add("huginn.files.max_total_mb", "number", 10240, n(1), n(10485760))
	add("huginn.jobs.expire_days", "number", 7, n(1), n(30))
	add("huginn.ledger.waiting", "number", 100000, n(1000), n(1000000))
	add("huginn.jobs.max_result_mb", "number", 512, n(1), n(5120))
	add("huginn.usage.keep_days", "number", 730, n(30), n(3650))
	zone := want["huginn.meter.timezone"]
	zone.Format = "timezone"
	want[zone.Name] = zone

	// The trace store is a resource: its fields come with the settings, as Odin declares them.
	for _, d := range settings.Resource("trace_store") {
		want[d.Name] = d
	}
	// So is the object store, where the files of a traced call go.
	for _, d := range settings.Resource("object_store") {
		want[d.Name] = d
	}
	want["odin.net.allow_private"] = settings.Def{Name: "odin.net.allow_private", Type: "bool", Default: true, WriteRole: "owner"}
	require.Equal(t, want, Settings().Defs())
}
