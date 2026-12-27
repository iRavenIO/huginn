# internal/app

Starts each service of Huginn: reads the boot settings, opens the stores, builds the routes, serves the public and the internal address, and stops in order. It also runs `migrate`.

## Files

| File | What it does |
|---|---|
| `app.go` | boot settings, start and stop, health and metrics, the wiring of each service |
| `name.go` | which part of each shared store is this installation's, one function for each store, and which products are on |
| `roles.go` | which role holds which permission |
| `roles_test.go` | the table of roles |
| `openapi_test.go` | `openapi.yaml` and the registered routes describe the same thing |
| `*_integration_test.go` | the services against the real stores: start and stop, catalogue writes, gateway without tables, meter, private addresses, cleanup, the trace store, files |

## Use

Check that the description and the routes agree.

```sh
go test -run OpenAPI ./internal/app
```

## Depends on

Every other package of `internal`, the root package (settings and migrations) and `odin/pkg`. Only `cmd/huginn` imports it.

## Rules

- Only `name.go` decides a prefix, a database or a mount.
- A permission is a row of `roles.go`, never a test of a role name in a handler.
- On stop, running calls are ended and settled before the program ends.

## Test

`go test ./internal/app` and `go test -tags=integration ./internal/app`. The tests that need tables are all here, because the migrations fix the table names. The integration tests need the development stack of [`odin`](https://github.com/iRavenIO/odin), cloned beside this repository (`../odin/dev/up.sh`). Without it they are skipped, and a skipped test is not a pass.

## Not finished

`jobs` registers the routes of jobs and files; a job takes the path of a call, so this service follows the catalogue and runs a gateway without doors. `catalog` follows it too, for a gateway that only answers what a call would get; it is ready without a catalogue.
