# internal/asmember

Reads routes of another product for a signed-in member, with that member's own token.

## Files

| File | What it does |
|---|---|
| `asmember.go` | the token of a request, and a client that reads the named paths and nothing else |

## Depends on

The standard library. `pastcalls` (three routes of Saga) and `gateway` (the lists of keys of Heimdall, for a try) import it.

## Rules

- Only `GET`, only below the base address, only the paths that the caller of the package names.
- No redirect is followed and no proxy of the environment is used.
- The token is kept by nobody and is in no log, event or error.

## Test

`go test ./internal/asmember`
