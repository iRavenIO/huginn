package choose

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/iRavenIO/huginn/internal/domain"
)

// The bound takes the dearest price of the input and of the output, and only the tiers that the size reaches.
func TestMost(t *testing.T) {
	r := &domain.DocRoute{Prices: map[string][]domain.Tier{
		"input_token":       {{TierFrom: 0, Credits: 1, Per: 1}, {TierFrom: 500, Credits: 100, Per: 1}},
		"cache_write_token": {{TierFrom: 0, Credits: 3, Per: 1}},
		"output_token":      {{TierFrom: 0, Credits: 2, Per: 1}},
		"reasoning_token":   {{TierFrom: 0, Credits: 5, Per: 1}},
		"request":           {{TierFrom: 0, Credits: 7, Per: 1}},
	}}
	assert.Equal(t, int64(100*3+10*5+7), Most(r, 100, 10))
	assert.Equal(t, int64(500*100+10*5+7), Most(r, 500, 10))
}
