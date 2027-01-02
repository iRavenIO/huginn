# migrations

The tables of Huginn. `huginn migrate` applies them; the root package embeds them in the program.

## Files

| File | What it does |
|---|---|
| `0001_init.sql` | the tables in rqlite: the catalogue, its version, jobs and files |
| `0002_file_object.sql` | where the object of a ready file is; the indexes of files |
| `0003_job_step.sql` | how far a job is and what it reserved; the indexes of jobs |
| `0004_ceiling_raise.sql` | the raise of a ceiling: its amount and its end |
| `0005_job_repeat.sql` | the Idempotency-Key of a job, hashed, and one job for each |
| `0006_run_frame.sql` | what the service that began a run has fixed for it |
| `0007_run_frame_told.sql` | what the ledger was told of a run |
| `clickhouse/` | the tables of the trace store; see its README |

## Use

The tests of the catalogue apply these files to a development stack.

```sh
go test -count=1 -tags=integration -run Catalog ./internal/app
```

## Depends on

`settings.go` embeds the files. `internal/app` applies them.

## Rules

- The text `{tenant}` in a file for rqlite stands for the installation's tenant and is replaced before it runs.
- Every table carries the tenant, when a row was made and last written, and by whom.
- A released file is not edited, not even its comments: the names of documents in some of them (`31-huginn-build.md`) point to papers that are not published. A change is a new, higher-numbered file.

## Test

Through `internal/app`. The integration tests need the development stack of [`odin`](https://github.com/iRavenIO/odin), cloned beside this repository (`../odin/dev/up.sh`). Without it they are skipped, and a skipped test is not a pass.

## Not finished

Nothing known is missing here.
