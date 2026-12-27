# internal/driver

The interface between the gateway and the providers' protocols, and the parts every driver shares.

## Files

| File | What it does |
|---|---|
| `driver.go` | the types of a call, the `Driver` interface, and a reader of JSON that changes a body without rewriting the rest |
| `answer.go` | the answer of a driver that reads through a codec: limits, faults, refusals, the estimate when no count came |
| `messages.go` | the text, the estimate and the error of the door `anthropic_messages` |
| `request.go` | the outgoing request, the shared classification and refusals |
| `registry.go` | the drivers by name; `ForDoor`, one that reads the requests of a door |
| `sse.go` | reads and writes event streams |
| `sse_test.go` | the tests of the streams |
| `openai/` | the driver of OpenAI and compatible providers |
| `anthropic/`, `gemini/`, `minimax/` | the drivers of these providers |
| `drivertest/` | helpers for their tests |
| `fake/` | a provider for tests |

## Use

Run the tests of the drivers.

```sh
go test ./internal/driver/...
```

## Depends on

Nothing of Huginn. `app`, `catalog`, `choose`, `gateway`, `xlate` and the drivers import it.

## Rules

- A `Target` never prints its secret.
- A fault holds no text of the provider and no address.
- A driver keeps every byte of a body it does not have to change.

## Test

`go test ./internal/driver/...`.

## Not finished

`openai` reads its answers with its own code, not with `answer.go`.
