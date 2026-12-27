package choose

import (
	"math"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/driver"
)

func TestCost_NothingUnpricedIsFreeAndNothingWraps(t *testing.T) {
	route := func(prices map[string][]domain.Tier) *domain.DocRoute { return &domain.DocRoute{Prices: prices} }
	two := map[string][]domain.Tier{"input_token": {{Credits: 3, Per: 1}, {TierFrom: 100, Credits: 5, Per: 1}},
		"output_token": {{Credits: 7, Per: 1}}}

	got, ok := Cost(route(two), driver.Usage{InputToken: 10, CachedInputToken: 1, OutputToken: 2, ReasoningToken: 1})
	assert.True(t, ok)
	assert.EqualValues(t, 30+3+14+7, got) // cached and reasoning tokens cost what input and output cost
	got, _ = Cost(route(two), driver.Usage{InputToken: 100})
	assert.EqualValues(t, 500, got)

	_, ok = Cost(route(map[string][]domain.Tier{"input_token": two["input_token"]}), driver.Usage{InputToken: 1, OutputToken: 1})
	assert.False(t, ok, "output has no price")
	_, ok = Cost(route(two), driver.Usage{InputToken: 1, Image: 1})
	assert.False(t, ok, "a picture cannot be counted")
	got, ok = Cost(route(two), driver.Usage{InputToken: math.MaxInt64, OutputToken: math.MaxInt64})
	assert.True(t, ok)
	assert.Equal(t, int64(math.MaxInt64), got)
	assert.True(t, TooLarge(got))
}

func TestCost_Video(t *testing.T) {
	seconds := &domain.DocRoute{Prices: map[string][]domain.Tier{"video_second": {{Credits: 100, Per: 1}}}}
	cost, ok := Cost(seconds, driver.Usage{VideoSecond: 4.5})
	assert.True(t, ok)
	assert.EqualValues(t, 500, cost)
	_, ok = Cost(&domain.DocRoute{}, driver.Usage{VideoSecond: 1})
	assert.False(t, ok, "a second without a price")
	_, ok = Cost(seconds, driver.Usage{InputToken: 1})
	assert.False(t, ok, "a call cannot count seconds")
}
