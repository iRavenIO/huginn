# internal/driver/fake

A provider for tests: a driver named `fake` that speaks the protocol of `openai`, and an HTTP server with scripted answers, failures, waits and streams.

## Files

| File | What it does |
|---|---|
| `fake.go` | the driver and the server |
| `jobs.go` | the jobs of kind `video` and `batch`, for the tests of `jobs` |
| `fake_test.go` | the tests |

## Use

Run the tests.

```sh
go test ./internal/driver/fake
```

## Depends on

`driver`, `driver/openai`. The integration tests of `gateway` use it.

## Rules

- The program does not register this driver (see `drivers` in `internal/app`), so an installation cannot use it.

## Test

`go test ./internal/driver/fake`.

## Not finished

Its calls speak no other protocol than `openai`'s; its jobs have their own small one.
