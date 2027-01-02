# internal/driver/anthropic

The driver of the provider `anthropic`. It serves `anthropic_messages` and `native` as they are, and `openai_chat` by translation.

## Files

| File | What it does |
|---|---|
| `driver.go` | builds the request, refuses what cannot be counted, estimates |
| `from_chat.go` | a chat as a Messages request, and the answer as a chat's |
| `usage.go` | reads the answer, plain or streamed, and counts the use |
| `jobs.go` | the job of kind `batch`: a Message Batch |
| `known.go` | paths, headers, models and suggested prices, with the pages read |
| `driver_test.go`, `testdata/` | tests and request and answer pairs |

## Use

```sh
go test ./internal/driver/anthropic
```

## Depends on

`driver`, `driver/openai` (the estimate and the text of a chat), `xlate`. `app` uses it.

## The provider

The public address is `https://api.anthropic.com`. Pages read on 2026-12-23:

- https://platform.claude.com/docs/en/api/overview
- https://platform.claude.com/docs/en/api/messages/create
- https://platform.claude.com/docs/en/build-with-claude/streaming
- https://platform.claude.com/docs/en/build-with-claude/handling-stop-reasons
- https://platform.claude.com/docs/en/api/errors
- https://platform.claude.com/docs/en/build-with-claude/compaction-threshold (part only)
- https://platform.claude.com/docs/en/models/overview
- https://platform.claude.com/docs/en/about-claude/pricing
- https://platform.claude.com/docs/en/api/messages/batches/create.md
- https://platform.claude.com/docs/en/api/messages/batches/retrieve.md
- https://platform.claude.com/docs/en/api/messages/batches/results.md
- https://platform.claude.com/docs/en/build-with-claude/batch-processing.md

On 2027-01-02:

- https://platform.claude.com/docs/en/build-with-claude/effort
- https://platform.claude.com/docs/en/api/versioning

## The batch

- `POST /v1/messages/batches`, then `GET /v1/messages/batches/{id}` until `processing_status` is `ended`; `POST .../{id}/cancel`. The results are read from `results_url`, a line a request.
- Every request must be one that a call could be. Its `model` is that of the route.
- Only a request that succeeded is charged. The provider charges a batch at half the price of a call; the route has one price, so a batch is counted at the price of a call, never below what it costs.
- No key against starting twice is documented, so a batch whose start had no answer is not started again.

## Rules

- Refused, since the units cannot count it: `speed` other than standard, `inference_geo` other than global, `fallbacks`, server tools (search, code execution and every tool not known to run at the caller), compaction, and `cache_control` with a life of one hour.
- A chat's `reasoning_effort` becomes `output_config.effort`. The models of `known.go` take `low`, `medium`, `high`, `xhigh` and `max`. Every other value, `none` and `minimal` too, and every level for a model that is not in the list, is refused with `details.feature: reasoning_effort` and the value. No level is raised or lowered without a word.
- A chat with `temperature` or `top_p` is refused by that name. The API version that the driver sends removed both, and the provider answers them with an error on every model.
- A native request goes to `v1/messages` only.
- A write to the cache for one hour that the provider reports anyway counts as 8/5 write tokens, the ratio of the two prices.
- When the answer lists `iterations`, their sum counts if it is larger than the totals.
- Usage is final when `message_delta` has `output_tokens`. A stream that stops before keeps the input counts of `message_start`.

## Choices where the documentation leaves it open, and limits

- A chat without a limit of output gets the known maximum of the model; for a model that is not known it is refused (`details.feature: max_tokens`), since the provider requires a limit.
- A chat's answer has no place for thinking, so thinking blocks are not in it. A chat also cannot send them back in a tool loop.
- `stop_sequence` and `end_turn` both become `stop`. `pause_turn`, `schema_enforcement_failed` and unknown reasons are an error; their usage is counted.
- Thinking that the provider does not show is not counted when a stream breaks before its count.

## Test

`go test ./internal/driver/anthropic`.

## Not finished

Token counting and the files of the provider.
