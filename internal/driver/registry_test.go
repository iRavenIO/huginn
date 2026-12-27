package driver_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/iRavenIO/huginn/internal/driver"
	"github.com/iRavenIO/huginn/internal/driver/openai"
)

// A request of a translated door is read alike whichever provider serves it. One of a provider's own door is
// that provider's to read, so no driver is named for it.
func TestForDoor(t *testing.T) {
	r := driver.NewRegistry(openai.New())
	d, ok := r.ForDoor(driver.DoorEmbeddings)
	assert.True(t, ok)
	assert.Equal(t, "openai", d.Name())
	for _, door := range []driver.Door{driver.DoorNative, driver.DoorAnthropicMessages, "nonsense"} {
		_, ok = r.ForDoor(door)
		assert.False(t, ok, door)
	}
}
