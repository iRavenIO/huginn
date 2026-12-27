# cmd

The programs of this module. There is one, `huginn`.

## Files

| File | What it does |
|---|---|
| `huginn/` | the program; see its README |

## Use

Print the release of a build from source.

```sh
go run ./cmd/huginn version
```

## Depends on

`cmd/huginn`. Nothing imports a package of `cmd`.

## Rules

- A program here only reads its arguments and calls `internal/app`, so that the behaviour is in packages that tests reach.

## Test

`go test ./cmd/...` (there are no test files).

## Not finished

Nothing more is planned in this folder.
