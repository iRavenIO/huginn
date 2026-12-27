# internal/driver/minimax

The driver of the provider `minimax`. It serves `openai_chat` and `native`; `app` adds `anthropic_messages` with `xlate`.

## Files

| File | What it does |
|---|---|
| `driver.go` | builds the request as `openai` does, without its options |
| `usage.go` | reads the answer, the fault in `base_resp`, the use and the end of a stream |
| `jobs.go` | the job of kind `video` |
| `known.go` | the path, models and suggested prices |
| `driver_test.go`, `testdata/` | tests and request and answer pairs |

## Use

```sh
go test ./internal/driver/minimax
```

## Depends on

`driver`, `driver/openai`. `app` uses it.

## The provider

The public address is `https://api.minimax.io/v1`. Pages read on 2026-12-23:

- https://platform.minimax.io/docs/api-reference/text-chat-openai.md
- https://platform.minimax.io/docs/api-reference/text-openai-api.md
- https://platform.minimax.io/docs/api-reference/text-prompt-caching.md
- https://platform.minimax.io/docs/api-reference/errorcode.md
- https://platform.minimax.io/docs/guides/text-models-matrix.md
- https://platform.minimax.io/docs/guides/pricing-paygo.md
- https://platform.minimax.io/docs/api-reference/video-generation-v2-create.md
- https://platform.minimax.io/docs/api-reference/video-generation-v2-query.md
- https://platform.minimax.io/docs/api-reference/video-generation-v2-delete.md

## The video

- `POST /v2/video_generation`, `GET /v2/query/video_generation/{id}`, `DELETE /v2/video_generation/{id}`, beside the `/v1` of the base address.
- Taken: `content` of texts and images, `resolution`, `duration` (4 to 15), `ratio`, `generate_audio`. Refused: a video or a sound put in, since it is charged by a length the estimate does not know, and `callback_url`.
- Counted by `usage.output_seconds`, unit `video_second`. A route has one price a second, while the provider's differs by resolution: set the price of the dearest resolution the model offers.
- Only a waiting task is cancelled, and only that end is documented as free. A failed task is counted by what was held.
- No key against starting twice is documented.

## Rules

- A fault can come with status 200 in `base_resp.status_code`. It ends the answer with an error and the provider's words are not passed on.
- Cached tokens are part of the prompt. Thinking (`reasoning_content`) is billed as output and counted.
- The native path is `chat/completions` only.

## Choices where the documentation leaves it open, and limits

- No end marker of a stream is documented. A stream is whole when a choice has a `finish_reason`, with or without `data: [DONE]`.
- No HTTP status for the codes of `base_resp` is documented. A fault with status 200 is therefore not retried.
- `completion_tokens_details.reasoning_tokens` is read when present; else all output is priced as output, which has the same price.
- The page of the usage schema defines only `total_tokens`; the other fields are taken from its examples and the page on caching.
- The price of DeepSeek-Flash is that of the peak hours.

## Test

`go test ./internal/driver/minimax`.

## Not finished

Speech and pictures.
