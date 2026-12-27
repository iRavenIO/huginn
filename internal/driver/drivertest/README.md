# internal/driver/drivertest

Test helpers for the drivers and for `xlate`.

## Files

| File | What it does |
|---|---|
| `drivertest.go` | runs the pairs of `testdata/`: request, what goes out, what comes back, what the caller gets and the use |
| `contract.go` | checks what every driver must do, and feeds a stream reader anything |

## Use

Call `drivertest.Run(t, driver)` in the package that has the `testdata/`.

## Depends on

`driver`, `odin/pkg/errs`. Only tests use it.

## Test

`go test ./internal/driver/...`.

## Not finished

Nothing.
