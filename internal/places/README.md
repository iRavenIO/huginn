# internal/places

Bounds the tries that run at once in one copy of the service: 4 in all, 2 of one member.

## Files

| File | What it does |
|---|---|
| `places.go` | takes a place and gives it back |

## Depends on

The standard library. `gateway` (the try of a whole call) and `pastcalls` (the tries on past calls) import it. Each has its own places.

## Rules

- Take a place only when the body is there and decoded, and give it back with `defer`.

## Test

`go test ./internal/places`
