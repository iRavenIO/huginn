// Facts of the provider's API, read on 2026-12-23 from its public documentation (ai.google.dev sends
// to these pages):
//
//	https://aistudio.google.com/api-reference/generate-content/generate-content.md
//	https://aistudio.google.com/api-reference/generate-content/stream-generate-content.md
//	https://aistudio.google.com/api-reference/caching (Content, Part, Tool, FunctionCallingConfig)
//	https://aistudio.google.com/api-reference/embeddings/batch-embed-contents.md
//	https://aistudio.google.com/docs/text-generation.md?generate-content=true (the key's header)
//	https://aistudio.google.com/docs/function-calling.md?generate-content=true
//	https://aistudio.google.com/docs/thought-signatures.md?generate-content=true
//	https://aistudio.google.com/docs/image-understanding.md?generate-content=true
//	https://aistudio.google.com/docs/file-input-methods.md?generate-content=true
//	https://aistudio.google.com/docs/api-errors.md?generate-content=true
//	https://aistudio.google.com/docs/pricing
//	https://aistudio.google.com/docs/models and /docs/models/<id>.md

package gemini

import "github.com/iRavenIO/huginn/internal/driver"

const (
	pathModels     = "/v1beta/models/"
	methodGenerate = "generateContent"
	methodStream   = "streamGenerateContent"
	methodEmbed    = "batchEmbedContents"
	headerKey      = "x-goog-api-key"
	// noSignature is the documented value for a call of a history that carries no thought signature,
	// which a chat cannot carry.
	noSignature = "skip_thought_signature_validator"
)

const million = 1_000_000

type tier struct{ from, input, cached, output int64 }

// text lists prices in credits for a million tokens. Thinking is billed as output.
func text(id string, context int64, tiers ...tier) driver.Model {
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
		ContextTokens: context, OutputTokens: 65_536, Prices: prices}
}

func embedding(id string, input int64) driver.Model {
	return driver.Model{UpstreamModel: id, Doors: []driver.Door{driver.DoorEmbeddings}, ContextTokens: 8192,
		Prices: map[string][]driver.Price{"input_token": {{Credits: input, Per: million}}}}
}

func known() []driver.Model {
	return []driver.Model{
		// The listed prices from 2027 on.
		text("gemini-3.8-flash", 1_048_576, tier{0, 1_500_000, 150_000, 7_500_000}),
		text("gemini-3.5-flash-lite", 1_048_576, tier{0, 300_000, 30_000, 2_500_000}),
		embedding("gemini-embedding-2", 200_000),
	}
}
