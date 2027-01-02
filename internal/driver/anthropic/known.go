// Facts of the provider's API, read on 2026-12-23 from its public documentation:
//
//	https://platform.claude.com/docs/en/api/overview (headers, version)
//	https://platform.claude.com/docs/en/api/messages/create
//	https://platform.claude.com/docs/en/build-with-claude/streaming
//	https://platform.claude.com/docs/en/build-with-claude/handling-stop-reasons
//	https://platform.claude.com/docs/en/api/errors
//	https://platform.claude.com/docs/en/build-with-claude/compaction-threshold (part only)
//	https://platform.claude.com/docs/en/models/overview
//	https://platform.claude.com/docs/en/about-claude/pricing
//
// and on 2027-01-02:
//
//	https://platform.claude.com/docs/en/build-with-claude/effort (the levels of each model)
//	https://platform.claude.com/docs/en/api/versioning (what this version removed)

package anthropic

import (
	"maps"
	"slices"

	"github.com/iRavenIO/huginn/internal/driver"
)

const (
	pathMessages  = "/v1/messages"
	apiVersion    = "2026-10-21"
	headerKey     = "x-api-key"
	headerVersion = "anthropic-version"
	headerBeta    = "anthropic-beta"
	headerID      = "request-id"
)

const million = 1_000_000

// tokens are list prices in credits for a million tokens: input, a write to the cache kept five
// minutes, a read from it and output. Thinking is billed as output.
func tokens(tiers map[int64][4]int64) map[string][]driver.Price {
	out := map[string][]driver.Price{}
	for _, from := range slices.Sorted(maps.Keys(tiers)) {
		t := tiers[from]
		for unit, credits := range map[string]int64{"input_token": t[0], "cache_write_token": t[1],
			"cached_input_token": t[2], "output_token": t[3], "reasoning_token": t[3]} {
			out[unit] = append(out[unit], driver.Price{TierFrom: from, Credits: credits, Per: million})
		}
	}
	return out
}

// efforts are the levels that every model of the list takes.
var efforts = []string{"low", "medium", "high", "xhigh", "max"}

func model(id string, tiers map[int64][4]int64) driver.Model {
	return driver.Model{UpstreamModel: id, Doors: []driver.Door{driver.DoorAnthropicMessages, driver.DoorOpenAIChat},
		ContextTokens: million, OutputTokens: 128_000, Prices: tokens(tiers), Efforts: efforts}
}

func known() []driver.Model {
	return []driver.Model{
		model("claude-fable-5-2", map[int64][4]int64{0: {8_000_000, 10_000_000, 200_000, 40_000_000}}),
		model("claude-opus-5-6", map[int64][4]int64{0: {4_000_000, 5_000_000, 200_000, 20_000_000}}),
		model("claude-sonnet-5-6", map[int64][4]int64{0: {2_000_000, 2_500_000, 100_000, 10_000_000}}),
		model("claude-haiku-5-5", map[int64][4]int64{0: {100_000, 125_000, 10_000, 500_000},
			100_001: {500_000, 625_000, 50_000, 2_500_000}}),
	}
}
