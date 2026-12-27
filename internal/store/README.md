# internal/store

Reads and writes the tables of the catalogue in rqlite.

## Files

| File | What it does |
|---|---|
| `store.go` | `Change`, the statements of one commit, and `SQL`, the store |

## Use

Run the tests of the writes, which stand in the root of the module.

```sh
go test -run Catalogue .
```

## Depends on

`domain`, `odin/pkg/rq`. `app`, `catalog` and `meter` use it.

## Rules

- Each statement of a commit does nothing when the catalogue's version moved, and the last one raises it.
- Only names written in this package reach the text of a statement; every value is a parameter.
- `Load` reads again when a write came in between, so the rows are of one version.

## Test

`catalogue_version_test.go` and `catalogue_writes_test.go` in the root; `internal/app` tries it on real tables.

## Not finished

Nothing here is missing.
