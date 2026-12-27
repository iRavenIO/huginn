// Facts of the provider's API, read on 2026-12-23 from its public documentation:
//
//	https://platform.minimax.io/docs/api-reference/text-chat-openai.md
//	https://platform.minimax.io/docs/api-reference/text-openai-api.md
//	https://platform.minimax.io/docs/api-reference/text-prompt-caching.md
//	https://platform.minimax.io/docs/api-reference/errorcode.md
//	https://platform.minimax.io/docs/guides/text-models-matrix.md
//	https://platform.minimax.io/docs/guides/pricing-paygo.md

package minimax

import "github.com/iRavenIO/huginn/internal/driver"

// The path after the base address, which ends in /v1.
const pathChat = "/chat/completions"

const million = 1_000_000

type tier struct{ from, input, cached, output int64 }

// model lists prices in credits for a million tokens. No write to the cache is charged or reported.
func model(id string, output int64, tiers ...tier) driver.Model {
	prices := map[string][]driver.Price{}
	for _, t := range tiers {
		for _, p := range []struct {
			unit    string
			credits int64
		}{{"input_token", t.input}, {"cached_input_token", t.cached}, {"output_token", t.output}, {"reasoning_token", t.output}} {
			prices[p.unit] = append(prices[p.unit], driver.Price{TierFrom: t.from, Credits: p.credits, Per: million})
		}
	}
	return driver.Model{UpstreamModel: id, Doors: []driver.Door{driver.DoorOpenAIChat},
		ContextTokens: million, OutputTokens: output, Prices: prices}
}

func known() []driver.Model {
	return []driver.Model{
		model("MiniMax-M4", 256_000, tier{0, 800_000, 50_000, 3_100_000}),
		model("MiniMax-M4-Highspeed", 256_000, tier{0, 1_600_000, 100_000, 6_200_000}),
		model("MiniMax-M3.1-Flash", 512_000, tier{0, 150_000, 15_000, 600_000}),
		model("MiniMax-M3", 512_000, tier{0, 300_000, 60_000, 1_200_000}, tier{512_001, 600_000, 120_000, 2_400_000}),
		// The price of the peak hours; outside them the provider charges half.
		model("DeepSeek-Flash", 384_000, tier{0, 300_000, 6_000, 1_200_000}),
	}
}
