package domain

import (
	"math"
	"math/bits"
)

// Units are what a price may count.
var Units = []string{"input_token", "cached_input_token", "cache_write_token", "output_token", "reasoning_token",
	"image", "audio_second", "video_second", "character", "request"}

// Price is one row: Credits for each Per units, from TierFrom tokens, from ValidFrom (milliseconds) on.
type Price struct {
	ID            string `json:"id"`
	ProviderID    string `json:"provider_id"`
	UpstreamModel string `json:"upstream_model"`
	Unit          string `json:"unit"`
	Credits       int64  `json:"credits"`
	Per           int64  `json:"per"`
	TierFrom      int64  `json:"tier_from"`
	ValidFrom     int64  `json:"valid_from"`
}

// Tier is a price as the published document holds it.
type Tier struct {
	TierFrom int64 `json:"tier_from"`
	Credits  int64 `json:"credits"`
	Per      int64 `json:"per"`
}

// Cost is quantity*credits/per, rounded up, in integers only. A result too large for int64 is the largest
// int64, so that a cost never turns small or negative. A negative input or per below one costs the largest too.
func Cost(quantity, credits, per int64) int64 {
	if quantity < 0 || credits < 0 || per <= 0 {
		return math.MaxInt64
	}
	high, low := bits.Mul64(uint64(quantity), uint64(credits))
	low, carry := bits.Add64(low, uint64(per-1), 0)
	high += carry
	if high >= uint64(per) {
		return math.MaxInt64
	}
	q, _ := bits.Div64(high, low, uint64(per))
	if q > math.MaxInt64 {
		return math.MaxInt64
	}
	return int64(q)
}
