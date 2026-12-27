package app

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

// Only the doors of the gateway are open to scripts of other origins. No route of the
// panel is, in any service.
func TestRouter_OtherOrigins(t *testing.T) {
	want := []string{"GET /huginn/v1/models", "POST /huginn/p/{driver}/{path...}", "POST /huginn/v1/chat/completions",
		"POST /huginn/v1/embeddings", "POST /huginn/v1/messages", "POST /huginn/v1/responses"}
	var open []string
	all := 0
	for _, service := range Services {
		p := &program{service: service}
		for _, r := range p.router().Routes() {
			all++
			if r.OtherOrigins {
				open = append(open, r.Pattern)
			}
		}
	}
	slices.Sort(open)
	require.Equal(t, want, open)
	require.Greater(t, all, len(want), "the panel's routes were looked at too")
}
