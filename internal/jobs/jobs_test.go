package jobs

import (
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/credential"
)

// Two applications that send the same key for one user do not meet, and nothing of the key is kept as it came.
func TestRepeatOf_AnApplicationHasKeysOfItsOwn(t *testing.T) {
	kept := func(c credential.Caller) string {
		r := httptest.NewRequest("POST", "/huginn/v1/jobs", nil)
		r.Header.Set("Idempotency-Key", "one")
		got, err := repeatOf(r.WithContext(credential.With(r.Context(), c)))
		require.NoError(t, err)
		assert.NotContains(t, got, "one")
		return got
	}
	own := kept(credential.Caller{Client: "web"})
	assert.Equal(t, own, kept(credential.Caller{Client: "other"}))
	assert.NotEqual(t, own, kept(credential.Caller{Client: "cli", App: true}))
	assert.NotEqual(t, kept(credential.Caller{Client: "cli", App: true}), kept(credential.Caller{Client: "ide", App: true}))
}
