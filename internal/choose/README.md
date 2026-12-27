# internal/choose

Lists the candidates of a call (a model and a route to a provider) in the order to try them, and prices them.

## Files

| File | What it does |
|---|---|
| `choose.go` | `Find`, `Visible`, `Candidates`, `Output`, `Cost` |
| `choose_test.go`, `policy_test.go` | the tests |

## Use

Run the tests.

```sh
go test ./internal/choose
```

## Depends on

`catalog`, `domain`, `driver`, `health`, `meterkeys`. Only `gateway` imports it.

## Rules

- A unit that a call uses and that has no price leaves the route out, so that nothing is counted as free.
- It reads only the index it is given and what `Query` hands it: no store of its own.
- Policies: `priority`, `split`, `cheapest`, `fastest`, `stable`, for a name's models and for a model's routes. `odin-policy` replaces both. A call pinned by `odin-model` or `odin-provider` adds nothing to the counters of a split.
- A route whose provider has no room in this minute is left out (`Query.Room`); choosing counts nothing.
- An open route is left out. One that is due goes first, for the call that won the probe.
- Under `split` a weight of 0 is not served. The order keeps each within one largest call above its share.

## Test

`go test ./internal/choose`.
