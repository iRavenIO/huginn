# internal/apitest

Holds the answers of real handlers against `openapi.yaml`, so that the description cannot say less or more than the service does. For tests only.

## Files

| File | What it does |
|---|---|
| `apitest.go` | `Operation` finds a described request; `Answer` checks one answer (status and JSON body); `Fields` checks that a request body names exactly the fields a handler reads |

## Use

The tests of the request bodies use `Fields`.

```sh
go test -run OpenAPI ./internal/catalog ./internal/meter
```

## Depends on

`kin-openapi` and `openapi.yaml`. The tests of `catalog` and `meter` import it.

## Rules

- An answer that is not JSON (a stream) is not looked at.
- A described object with `additionalProperties: false` fails on a field that was not described.

## Test

It has no tests of its own; its users test it.

## Not finished

The gateway's tests do not use it.
