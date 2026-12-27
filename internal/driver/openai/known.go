// Facts of the provider's API, read on 2026-12-22 from its public documentation:
//
//	https://developers.openai.com/api/reference/overview (authentication, request id)
//	https://developers.openai.com/api/reference/resources/chat/subresources/completions/methods/create
//	https://developers.openai.com/api/reference/resources/chat/subresources/completions/streaming-events
//	https://developers.openai.com/api/reference/resources/responses/methods/create (first part only)
//	https://developers.openai.com/api/reference/resources/responses/streaming-events (parts only)
//	https://developers.openai.com/api/docs/guides/streaming-responses
//	https://developers.openai.com/api/docs/guides/websocket-mode (response.completed holds "response")
//	https://developers.openai.com/api/docs/guides/reasoning (usage of a response)
//	https://developers.openai.com/api/docs/guides/text
//	https://developers.openai.com/api/docs/guides/function-calling
//	https://developers.openai.com/api/docs/guides/prompt-caching (cached and written tokens are part of input)
//	https://developers.openai.com/api/reference/resources/embeddings/methods/create
//	https://developers.openai.com/api/docs/guides/error-codes
//	https://developers.openai.com/api/docs/pricing
//	https://developers.openai.com/api/docs/guides/images-vision
//	https://developers.openai.com/api/docs/guides/file-inputs
//	https://developers.openai.com/api/docs/models/all
//	https://developers.openai.com/api/docs/models/gpt-6.3-astra, gpt-6.2-sol, gpt-6.1-terra, gpt-6-luna

package openai

import "github.com/iRavenIO/huginn/internal/driver"

// The paths after the base address.
const (
	pathChat       = "/chat/completions"
	pathResponses  = "/responses"
	pathEmbeddings = "/embeddings"
)

// The provider's headers. allowed are the caller's headers that are sent on.
const (
	headerOrganization = "OpenAI-Organization"
	headerProject      = "OpenAI-Project"
	headerRequestID    = "X-Request-Id"
)

var allowed = []string{"X-Client-Request-Id"}

// Long-context prices apply to the whole request above 272,000 input tokens.
const longFrom = 272_001

const million = 1_000_000

// tokens is the list prices of a model. Each number is credits for a million tokens, which is the
// listed dollar price times a million: 8.00 dollars is 8,000,000 and 0.125 dollars is 125,000.
// Cache writes are priced at the default 30 minute retention; reasoning tokens are billed as output.
func tokens(short, long [4]int64) map[string][]driver.Price {
	out := map[string][]driver.Price{}
	for i, t := range [][4]int64{short, long} {
		from := int64(i) * longFrom
		for unit, credits := range map[string]int64{
			"input_token": t[0], "cached_input_token": t[1], "cache_write_token": t[2],
			"output_token": t[3], "reasoning_token": t[3],
		} {
			out[unit] = append(out[unit], driver.Price{TierFrom: from, Credits: credits, Per: million})
		}
	}
	return out
}

func text(id string, prices map[string][]driver.Price) driver.Model {
	return driver.Model{
		UpstreamModel: id, Doors: []driver.Door{driver.DoorOpenAIChat, driver.DoorOpenAIResponses},
		ContextTokens: 1_050_000, OutputTokens: 128_000, Prices: prices,
	}
}

func embedding(id string, input int64) driver.Model {
	return driver.Model{
		UpstreamModel: id, Doors: []driver.Door{driver.DoorEmbeddings}, ContextTokens: 8192,
		Prices: map[string][]driver.Price{"input_token": {{Credits: input, Per: million}}},
	}
}

// Each row is input, cached input, cache write, output: first the short context, then the long one.
func known() []driver.Model {
	return []driver.Model{
		text("gpt-6.3-astra", tokens(
			[4]int64{8_000_000, 400_000, 10_000_000, 40_000_000},
			[4]int64{16_000_000, 800_000, 20_000_000, 60_000_000})),
		text("gpt-6.2-sol", tokens(
			[4]int64{2_000_000, 100_000, 2_500_000, 10_000_000},
			[4]int64{4_000_000, 200_000, 5_000_000, 15_000_000})),
		text("gpt-6.1-terra", tokens(
			[4]int64{1_000_000, 50_000, 1_250_000, 5_000_000},
			[4]int64{2_000_000, 100_000, 2_500_000, 7_500_000})),
		text("gpt-6-luna", tokens(
			[4]int64{100_000, 10_000, 125_000, 500_000},
			[4]int64{200_000, 20_000, 250_000, 750_000})),
		embedding("text-embedding-3-small", 20_000),
		embedding("text-embedding-3-large", 130_000),
	}
}
