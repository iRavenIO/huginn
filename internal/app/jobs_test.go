package app

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/iRavenIO/huginn/internal/driver"
)

// One driver runs each kind, also behind a wrapper.
func TestDrivers_JobKinds(t *testing.T) {
	kinds := map[string][]string{}
	all := drivers()
	for _, name := range all.Names() {
		d, _ := all.Get(name)
		if j, ok := driver.Jobs(d); ok {
			for _, k := range j.JobKinds() {
				kinds[k] = append(kinds[k], name)
			}
		}
	}
	assert.Equal(t, map[string][]string{"batch": {"anthropic"}, "video": {"minimax"}}, kinds)
}
