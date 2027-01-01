# internal/meterkeys

The meter's keys in the cache and the scripts that change them. The gateway reserves and settles here on the path of a call; the meter service repairs and reads.

## Files

| File | What it does |
|---|---|
| `cells.go` | which cells a call counts in |
| `meter.go` | reserve, adjust, settle, release, renew, state, warnings |
| `rate.go` | rate limits per minute and calls in flight |
| `provider.go`, `provider.lua`, `spend.lua` | a provider's requests and tokens a minute, on the cache's time |
| `renewopen.lua` | renews the lease of a call in flight |
| `marks.go`, `under.lua`, `refused.lua` | the marks of the ceiling alerts, telling a refusal near a ceiling, and clearing when no cell is over |
| `service.go` | heartbeats, lost and expired holds, locks, rebuild and correction |
| `lib.lua` | the checks put before every script |
| `reserve.lua` | holds an amount in every cell or in none |
| `adjust.lua` | changes a held amount |
| `settle.lua` | counts the real cost and ends a hold |
| `run.go`, `run.lua`, `frame.lua` | the ceiling of one run, which a call makes and the cache alone holds, and the frame of a run, which comes from a table |
| `release.lua` | releases a lost hold |
| `renew.lua` | moves a hold's expiry |
| `hold.lua` | reads a hold |
| `dead.lua` | releases a hold of a silent gateway copy |
| `expired.lua` | lists what is past its time |
| `beat.lua` | records a heartbeat |
| `correct.lua` | writes cells at a rebuild or comparison |
| `state.lua` | reads cells |
| `warn.lua` | marks warnings that are due |
| `rate.lua` | admits a call against rate limits |
| `finish.lua` | ends a call in the rate limits |
| `unlock.lua` | gives back a lock of its owner |
| `cells_test.go` | tests of the cells |
| `meter_integration_test.go` | the scripts against the real cache |
| `look_integration_test.go` | asking without counting writes nothing |
| `provider_integration_test.go` | providers' limits, leases and clearing |

## Use

Run the unit tests of the cells.

```sh
go test ./internal/meterkeys
```

## Depends on

`domain`, `odin/pkg/cache`, `clock`. `app`, `choose`, `gateway` and `meter` import it.

## Rules

- Every error means: refuse the call.
- A script reads and checks everything before it writes, so it never stops halfway.
- A reservation holds in every cell or in none. A hold settles once.
- `MayAdmit` and `MayReserve` ask the same scripts as `Admit` and `Reserve`, in the mode `look`, which ends before the first write. Any mode but `take` and `look` is an error. A new write goes after that line.
- The cache's client may put the installation's name before every key. So a script takes its keys from `KEYS`, or forms them from one of `KEYS`, and never from `ARGV`. A key that a script gives back is one the caller can send again: `held` gives a hold's cells without what stood before them.
- Time comes from the given clock, but for the providers' minutes, which are the cache's.

## Test

`go test ./internal/meterkeys` and `go test -tags=integration ./internal/meterkeys`. The integration tests need the development stack of [`odin`](https://github.com/iRavenIO/odin), cloned beside this repository (`../odin/dev/up.sh`). Without it they are skipped, and a skipped test is not a pass.

## Known limits

The minute of the limits of an installation, user and key, and the leases of the calls in flight, are by each gateway's own clock. Copies whose clocks differ count in different minutes near a boundary, and one that is ahead by more than the lease lets another copy's calls go early. Keep the clocks of the gateways in step. The providers' minutes are the cache's.

The ceiling of a run is in the cache alone, with what is counted in it. A rebuild makes it again from the records of usage for each run that called in the last 24 hours (`runs.go` in `internal/meter`). The hourly comparison leaves the runs out. A job that still holds an amount brings its limit back. After a job settles, its run keeps the longer life that the job gave it, 9 days by default.
