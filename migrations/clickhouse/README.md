# migrations/clickhouse

The tables of Huginn in the trace store (ClickHouse).

## Files

| File | What it does |
|---|---|
| `0001_usage.sql` | `{huginn}.usage`, one row for each call |
| `0002_stands_for.sql` | the number of refused calls that one row is for |
| `0003_refused_by.sql` | the ceiling's cell that refused a call |
| `0004_run.sql` | the counter of the run that a call belongs to, and its ceiling |
| `0005_retry.sql` | what a refused call was told of sending it again |

## Use

The tests make a table of their own from this file.

```sh
go test -count=1 -tags=integration -run Usage ./internal/meter
```

## Depends on

`huginn migrate` applies it when a trace store is set; otherwise the service `meter` does, once the owner chose one. `internal/meter` reads and writes the table.

## Rules

- A file writes `{huginn}` for the database and never its name: several installations share a trace store, and each has a database of its own. `shared_test.go` in the root refuses another form.
- The user of the trace store needs `CREATE TABLE`, `ALTER`, `INSERT` and `SELECT` on that database, and nothing more.
- Sums are read with `FINAL`, so that a row that arrived twice counts once.

## Test

`internal/meter`. The integration tests need the development stack of [`odin`](https://github.com/iRavenIO/odin), cloned beside this repository (`../odin/dev/up.sh`). Without it they are skipped, and a skipped test is not a pass.

## Not finished

Nothing known is missing here.
