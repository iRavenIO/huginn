# internal/driver/gemini

The driver of the provider `gemini`. It serves `native` as it is, and `openai_chat` and `embeddings` by translation.

## Files

| File | What it does |
|---|---|
| `driver.go` | builds the request, checks a native body, classifies, estimates |
| `from_chat.go` | a chat and embeddings in the provider's form |
| `usage.go` | reads the answer, counts the use, writes the door's answer |
| `known.go` | paths, the key's header, models and suggested prices |
| `driver_test.go`, `testdata/` | tests and request and answer pairs |

## Use

```sh
go test ./internal/driver/gemini
```

## Depends on

`driver`, `driver/openai` (the estimate and the text of a chat), `xlate`. `app` uses it.

## The provider

The public address is `https://generativelanguage.googleapis.com`. Pages read on 2026-12-23 (ai.google.dev sends to them):

- https://aistudio.google.com/api-reference/generate-content/generate-content.md
- https://aistudio.google.com/api-reference/generate-content/stream-generate-content.md
- https://aistudio.google.com/api-reference/caching
- https://aistudio.google.com/api-reference/embeddings/batch-embed-contents.md
- https://aistudio.google.com/docs/text-generation.md?generate-content=true
- https://aistudio.google.com/docs/function-calling.md?generate-content=true
- https://aistudio.google.com/docs/thought-signatures.md?generate-content=true
- https://aistudio.google.com/docs/image-understanding.md?generate-content=true
- https://aistudio.google.com/docs/file-input-methods.md?generate-content=true
- https://aistudio.google.com/docs/api-errors.md?generate-content=true
- https://aistudio.google.com/docs/pricing, https://aistudio.google.com/docs/models

The provider calls `generateContent` its older interface; it is still documented and is what this driver speaks.

## Rules

- The native path is `generateContent`. The model goes into the address, so the field `model` is taken out of the body.
- Guards read the text of a native body: the parts of the system instruction and of the contents, and the strings of function calls and their results. Text inside `inlineData` is not read.
- An error of the native door has the provider's shape, with the code of the gateway as `reason`.
- A name is read in camelCase and snake_case alike; one field under both is refused.
- Refused on the native door: a service tier other than standard, tools with a price per query, output other than text, and the settings for speech and pictures.
- A wrong key is answered with 400 `API_KEY_INVALID`: that is for the next provider.
- Cached tokens are part of the prompt. Thought tokens are beside the candidates and priced as output. Tokens of tool use prompts are added to the input.

## Choices where the documentation leaves it open, and limits

- A chat cannot carry thought signatures, which newer models require on a tool call. The documented value `skip_thought_signature_validator` is sent. The provider discourages it, so answers in tool loops may be weaker.
- No end of a stream is documented beside `finishReason`: a stream without one is broken.
- No error inside a stream is documented: a member `error` ends the answer with an error.
- Base64 embeddings are refused, as their layout is not documented. Libraries that ask for base64 by default must ask for `float`.
- The largest batch of embeddings is not documented; the provider refuses it.
- A picture's address is sent without a media type, which is optional.
- Sound has its own price on some models and counts as tokens of input here.
- A chat's `user` and `parallel_tool_calls: false` have no field here and are refused.

## Test

`go test ./internal/driver/gemini`.

## Not finished

Streams of the native door, files and cached content.
