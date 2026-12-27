# cmd/huginn

The one program of Huginn. Its one argument chooses a service (`gateway`, `catalog`, `meter`, `jobs`), `migrate`, or `version`. One image serves every role.

## Files

| File | What it does |
|---|---|
| `main.go` | reads the argument, stops on SIGTERM or an interrupt, and turns the result into an exit status |

## Use

These two need no other program. A service or `migrate` also needs the boot settings listed in the root README.

```sh
go run ./cmd/huginn version
go run ./cmd/huginn        # prints the usage, exit status 2
```

## Depends on

`internal/app`, `odin/pkg/version`.

## Rules

- Exit status 2: wrong arguments. `version.ExitRefused`: the installation's version does not allow this release to start. 1: any other fault.
- The time zones are compiled in (`time/tzdata`), since the meter's windows need them and an image may hold none.

## Test

`go test ./cmd/...` (there are no test files). `internal/app` tests what the arguments start.

## Not finished

Nothing known is missing here.
