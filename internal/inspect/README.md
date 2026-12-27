# inspect

Two routes of the service `catalog` that look at the providers, and the try of a model guard (`guard.go`):
`GET /huginn/v1/admin/health` and `POST /huginn/v1/admin/providers/{id}/test`.

## Files

| File | What it does |
|---|---|
| `inspect.go` | the routes and their permissions; the health of the routes |
| `test.go` | the test call: price, hold, one call, the code of the answer |
| `guard.go` | the try of a model guard: one request, held and settled like a test |
| `settle.go` | the settlement and the usage record, and what waits to be sent |

## Use

Run the tests with the development stack.

```sh
go test -tags=integration ./internal/inspect
```

## Depends on

`catalog`, `choose`, `domain`, `driver`, `gateway` (the transport and the subject of the record), `health`,
`meterkeys`, `alerts`, `store`, `odin/pkg`. `app` imports it.

## Rules

- A test call never runs without a hold, and its hold is settled once.
- Nothing the provider said, and not its address or secret, is answered or logged.
- A cache that does not answer is never shown as a healthy route.

## Test

`go test -tags=integration ./internal/inspect`, against the development stack of [`odin`](https://github.com/iRavenIO/odin), cloned beside this repository (`../odin/dev/up.sh`).
Without `dev/stack.env` above this folder the tests are skipped, and a skipped test is not a pass.

## Known limits

- A settlement or record that could not be sent waits in memory. A catalog service that stops while the cache or
  the queue is down loses it; the hold then ends by its expiry.
- A test call and a try do not count against the provider's limits a minute.
- A try asks the first priced route only: no retry and no other route.
