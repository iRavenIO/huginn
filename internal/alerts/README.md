# internal/alerts

The alerts of Huginn: their keys and severities, and publishing them.

## Files

| File | What it does |
|---|---|
| `alerts.go` | the kinds, `Teller`: marks a change, publishes it, keeps what the queue did not take |

## Use

The gateway and the meter make a `Teller` over the marks of `health` or of `meterkeys`.

## Depends on

`odin/pkg/queue` and `logx`. `gateway` and `meter` import it.

## Rules

- A key is the name and, when there is one, the id of the thing. `data` holds ids and numbers only, never a name: Odin reads the name of a group or a key itself.
- A change is published only while the mark still agrees with it.
- What waits for the queue is lost if the service stops first.

## Test

The tests of `gateway` and `meter` cover it: `go test -tags=integration ./internal/gateway ./internal/meter`.
