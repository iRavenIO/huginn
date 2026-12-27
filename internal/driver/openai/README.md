# internal/driver/openai

The driver of the provider `openai` and of every provider compatible with it.

## Files

| File | What it does |
|---|---|
| `driver.go` | builds the outgoing request, sorts the outcome of a try, finds the caller's text, estimates the use |
| `known.go` | paths, headers that are sent on, and known models with suggested prices |
| `usage.go` | reads the answer, plain or streamed, and counts the use |
| `driver_test.go` | tests of requests, answers and usage |
| `limits_test.go` | tests of the limits of a request |

## Use

Run the tests.

```sh
go test ./internal/driver/openai
```

## Depends on

`driver`, `odin/pkg/errs`. `app` and `fake` use it.

## Rules

- Only named headers are sent on. The caller's credential and the `odin-` headers never reach a provider.
- A plain answer is asked for (`Accept-Encoding: identity`): its usage and the trace are read from it. A compressed one is passed on unread with its `Content-Encoding`; a compressed refusal is opened (gzip) to take the key out, or replaced.
- The estimate counts generously, since it is what gets reserved.
- A refusal of the provider uses nothing. A stream without a count uses the estimate.

## Test

`go test ./internal/driver/openai`.

## Not finished

Nothing. `app` adds the door `anthropic_messages` with `xlate`.
