# internal/jobs

The service `jobs`: the jobs (calls whose result comes later) and the files a caller gives a model or receives from one. A file's bytes go between the caller and the object store; the service signs addresses, checks what arrived and removes what has passed its time.

## Files

| File | What it does |
|---|---|
| `jobs.go` | the routes of a job |
| `run.go` | the questions to a provider, the result, the end of a job |
| `files.go` | the routes, who may do what, open and complete a file |
| `remove.go` | removal of one file, of a deleted owner's files, and the timer |
| `objects.go` | the object store: signed addresses, size, copy (with `minio-go`, which `pkg/blob` already uses) |

## Use

```sh
huginn jobs
```

## Depends on

rqlite, the cache, the queue (`odin.heimdall.user.deleted`, `odin.heimdall.key.revoked`), `gateway` (the steps of a call, the provider, the meter), the catalogue and the object store of `odin.resource.object_store`. The callers must reach the store's endpoint: the signed addresses lead there.

## Rules

| Rule | Why |
|---|---|
| Another's file is `404`, as one that is not there | an id must not tell that a file exists |
| The content of a file goes to its owner only; `huginn.jobs.read` shows facts | a reader sees facts and never content |
| Paths are made of ids only | a caller's text reaches no path |
| A completed file is a copy at a path no upload address leads to | what was checked is what is read |
| Removal: the row passes its time, then the objects go, then the row | a row never offers a file that is gone, and a failure is tried again |
| No address and no content in a log, a trace or an event | an address is the file for as long as it lives |
| A start with an `Idempotency-Key` is one job for each owner and application, and the row decides | a caller that lost the answer must not pay twice |
| The key and the request are kept hashed, as long as the row of the job | nothing of the caller's text is kept |

## A job

| Step of the row | What happens | If the copy dies here |
|---|---|---|
| `starting` | the row is written, then the provider is asked | after 10 minutes the job fails and what was held is counted; it is never started again |
| `polling` | asked after 5 s, then doubling to 5 min; the result is stored | asked again |
| `ending` | the hold is settled and the record of usage sent | done again; a hold settles once and a record is one row |
| `settled` | `odin.huginn.job.finished` is sent | sent again |
| `done` | | |

A request refused before a provider took it leaves no row, so its key is free again. A repeat that meets such a request while it runs gets its job, which is gone a moment later.

Nothing is counted as free because something failed: where the provider does not say what was used, what was held is counted.

## Test

Through `internal/app` (`files_integration_test.go`, `jobs_integration_test.go`), against the development stack.

## Not finished

A job has no trace of its content.
