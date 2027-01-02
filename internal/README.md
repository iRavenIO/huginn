# internal

All the code of Huginn that other modules may not import.

## Files

| File | What it does |
|---|---|
| `app/` | starts the services and `migrate` |
| `gateway/` | the path of a call |
| `catalog/` | providers, models and names: routes, publication, following |
| `meter/` | the record of usage, holds, ceilings, limits |
| `jobs/` | the jobs, and the files a caller gives a model or receives from one |
| `respcache/` | the kept answers of the names that cache |
| `inspect/` | the health of the routes and the test call of a provider |
| `pastcalls/` | a guard or a rule tried on past calls, which it reads from Saga for a member |
| `asmember/` | reads named routes of another product with a member's own token |
| `places/` | how many tries run at once, in all and of one member |
| `arrive/` | the time in which the body of a request must arrive, for every route |
| `alerts/` | the alerts: their keys, and telling them once for all copies |
| `rules/` | the rules of a call and its tags |
| `guards/` | the guards of a call: what they find in a text and in an answer |
| `meterkeys/` | the meter's keys and scripts in the cache |
| `choose/` | candidates and prices of a call |
| `domain/` | types and rules without stores or HTTP |
| `ledger/` | tells Vör, the ledger, of frames, usage and keys of providers |
| `health/` | route health, the breaker and the split counters that the copies share |
| `driver/` | the providers' protocols |
| `xlate/` | translation between the doors and the drivers |
| `store/` | the catalogue's tables in rqlite |
| `apitest/` | holds answers against `openapi.yaml` in tests |

## Use

Run the unit tests of all packages.

```sh
go test ./internal/...
```

## Depends on

`odin/pkg/*` for credentials, stores, the queue, settings and logging. `cmd/huginn` enters through `internal/app`.

## Rules

- `domain` and `driver` import no other package of this folder. Keep it so: every other package builds on them.
- A gateway reads no table. It works from the published catalogue in the cache.

## Test

`go test ./internal/...`, and with the stack `go test -tags=integration ./...`. The integration tests need the development stack of [`odin`](https://github.com/iRavenIO/odin), cloned beside this repository (`../odin/dev/up.sh`). Without it they are skipped, and a skipped test is not a pass.

## Not finished

See the README of each folder.
