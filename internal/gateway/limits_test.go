package gateway

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/iRavenIO/odin/pkg/credential"

	"github.com/iRavenIO/huginn/internal/catalog"
	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/meterkeys"
)

func TestRate_DefaultsForUserAndKey(t *testing.T) {
	n := func(v int64) *int64 { return &v }
	index := &catalog.Index{Catalogue: domain.Catalogue{Limits: []domain.Limit{
		{SubjectKind: "installation", RPM: n(100)},
		{SubjectKind: "user_default", RPM: n(10), TPM: n(1000)},
		{SubjectKind: "key_default", Concurrent: n(3)},
		{SubjectKind: "user", SubjectID: "usr_own", RPM: n(50)},
		{SubjectKind: "key", SubjectID: "key_own", TPM: n(7)},
	}}}
	of := func(user, key string) []meterkeys.Subject {
		return (&call{index: index, caller: credential.Caller{User: user, Key: key}}).subjects()
	}
	all := meterkeys.Subject{Kind: "installation", ID: "-", RPM: n(100)}
	assert.Equal(t, []meterkeys.Subject{all, {Kind: "user", ID: "usr_x", RPM: n(10), TPM: n(1000)},
		{Kind: "key", ID: "key_x", Concurrent: n(3)}}, of("usr_x", "key_x"))
	// A row of its own stands for all of the default, also where it says nothing.
	assert.Equal(t, []meterkeys.Subject{all, {Kind: "user", ID: "usr_own", RPM: n(50)}, {Kind: "key", ID: "key_own", TPM: n(7)}},
		of("usr_own", "key_own"))
	assert.Equal(t, []meterkeys.Subject{all, {Kind: "key", ID: "key_x", Concurrent: n(3)}}, of("", "key_x"))
	assert.Equal(t, []meterkeys.Subject{all, {Kind: "user", ID: "usr_x", RPM: n(10), TPM: n(1000)}}, of("usr_x", ""))
}

// With the narrow right a wished model outside the chain brings no guard, also from a caller with the right to any model.
func TestWish_GuardNamesOfTheNarrowRight(t *testing.T) {
	index := &catalog.Index{BySlug: map[string]*domain.DocModel{"the-other": {ID: "mdl_b"}},
		Holders: map[string][]string{"mdl_b": {"nam_b"}}}
	found := &domain.DocName{ID: "nam_a"}
	caller := credential.Caller{Kind: credential.Key, Scopes: []string{"huginn.route.any_model"}}
	c := &call{index: index, found: found, caller: caller}
	c.wishes.Model = "the-other"
	assert.Equal(t, []string{"nam_a", "nam_b"}, c.guardNames())
	c.chainOnly = true
	assert.Equal(t, []string{"nam_a"}, c.guardNames())
}

func TestWish_CacheNoStore(t *testing.T) {
	for value, want := range map[string]bool{"no-store": true, "": false, "no-cache": false, "max-age=0": false} {
		h := http.Header{}
		h.Set("Odin-Cache", value)
		assert.Equal(t, want, noStore(h), value)
	}
}
