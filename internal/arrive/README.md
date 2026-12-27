# internal/arrive

Gives the body of every request 20 seconds to arrive. `internal/app` puts it around the whole public router of each service.

## Files

| File | What it does |
|---|---|
| `arrive.go` | sets the end, and takes it away when the whole body is there |

## Depends on

The standard library. Only `app` imports it.

## Rules

- A route needs nothing for it. It still bounds the size, by `httpx.Decode`, and takes a place or a counter only after that.
- A door that takes longer bodies sets its own time in its place.
- A request without a body gets no end: one that passes would end the request.

## Test

`go test ./internal/arrive`. `TestBodies_EveryRoute` in `internal/app` walks the routes of every service.
