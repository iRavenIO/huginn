# internal/domain

The types and rules of Huginn that touch no store and no HTTP.

## Files

| File | What it does |
|---|---|
| `ids.go` | the prefixes of ids |
| `errors.go` | registers Huginn's error codes |
| `catalogue.go` | the rows of the catalogue, the published document, and its encoding |
| `validate.go` | the rules a document must hold |
| `price.go` | prices and the cost of a quantity, in integers |
| `window.go` | the windows day, week and month of a ceiling, in a time zone |
| `catalogue_test.go` | tests of the document and the rules |
| `window_test.go` | tests of the windows |

## Use

Run the tests.

```sh
go test ./internal/domain
```

## Depends on

`odin/pkg/errs` only. `app`, `catalog`, `choose`, `gateway`, `meter`, `meterkeys` and `store` import it.

## Rules

- Money is in credits (millionths of a US dollar), in integers. A cost too large is the largest integer, never a small or negative one.
- A week begins on Monday. An empty time zone or `Local` is refused, since it would follow the machine.

## Test

`go test ./internal/domain`.

## Not finished

Nothing known is missing here.
