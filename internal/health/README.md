# internal/health

What the copies of the gateway share to choose a route: health and breaker of each route, the credits a `split` has served, and which alerts are up.

## Files

| File | What it does |
|---|---|
| `health.go` | the store, and the view in memory |
| `report.lua`, `read.lua` | take in the result of a try; read one route |
| `health_integration_test.go` | the breaker, with two copies on one cache |

## Use

`Report` after each try. `Refresh` every 2 seconds; `State` reads the memory only. `Probe` takes the turn through an open route; `MayProbe` only tells whether it is free.

## Depends on

`odin/pkg/cache`. `gateway` and `choose` use it.

## Rules

- Times come from the cache. A copy's clock only measures how long ago it read.
- While the cache does not answer, the last view stands; a route never read is healthy. Calls are refused then anyway, for want of a hold.
- The alerts that are up are marked in one hash, without an end.
- A route's keys are kept 7 days after its last try, a split's counters 90 days.

## Test

`go test -tags=integration ./internal/health` with the development stack.

## Not finished

Nothing known. The provider's own `rpm` and `tpm` are counted in `meterkeys`.
