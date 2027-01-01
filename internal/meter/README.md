# internal/meter

The service `meter`: it writes the record of settled calls, releases the holds of dead gateways, rebuilds and compares the ceilings' counters (cells), and answers about usage, ceilings and limits.

## Files

| File | What it does |
|---|---|
| `meter.go` | `Service` and its background work, with the reaper of holds |
| `ceilings.go` | clears the ceiling alerts that no longer hold |
| `record.go` | takes settled calls from the queue into ClickHouse |
| `rebuild.go` | fills the cells after a loss of the cache, and compares them with the record |
| `runs.go` | what each run has spent, for its counter at a rebuild |
| `frames.go` | what the service that began a run has fixed for it: its table, its routes, its end, and what such a run has spent |
| `cleanup.go` | removes the ceilings and limits of a deleted user, key or group, and first the cached answers of a deleted user |
| `routes.go` | the routes of ceilings, limits, cell state and `usage/me` |
| `usage.go` | the questions of usage, checked and run |
| `trace.go` | connects to the trace store that the settings name |
| `meter_integration_test.go` | all of it against the real stores |
| `openapi_test.go` | the request bodies of the description are the fields that are read |
| `percent_test.go` | the part of a ceiling that is used |

## Use

Run the tests of the caller's own usage. They need the development stack.

```sh
go test -count=1 -tags=integration -run 'UsageMe|Percent' ./internal/meter
```

## Depends on

`catalog`, `domain`, `meterkeys`, `store`, `odin/pkg`. Only `app` imports it.

## Rules

- Until the cells are right, `ready` is not set and every call is refused.
- Rows are inserted by the names of their columns, so an older copy goes on writing when a newer one has added a column.
- A usage message is acknowledged only after it is written. The same call twice makes one row.
- Units of a hit of the answer cache (`cached`) count in no sum; the call counts, and `saved_credits` says what it saved.
- A question of usage reaches the store only as parameters.
- `usage/me` takes the user from the credential, never from the request.
- A ceiling of the installation or of a group counts what others spent. `usage/me` answers only its used percent, unless the caller holds `huginn.usage.read`. The amounts of the caller's user and key are always answered.

## Test

`go test ./internal/meter` and `go test -tags=integration ./internal/meter`. The integration tests need the development stack of [`odin`](https://github.com/iRavenIO/odin), cloned beside this repository (`../odin/dev/up.sh`). Without it they are skipped, and a skipped test is not a pass.

## Not finished

`GET /huginn/v1/ceilings/state` answers amounts to every caller with `huginn.ceilings.read`.
