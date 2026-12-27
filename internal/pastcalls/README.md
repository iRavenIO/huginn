# pastcalls

Two routes of the service `catalog` that try a guard or a rule on calls that already happened, before it is saved
: `POST /huginn/v1/admin/guards/try-past` and `POST /huginn/v1/admin/rules/try-past`.

## Files

| File | What it does |
|---|---|
| `route.go` | the routes, who may try, the record of the look, the bounds and the answer |
| `saga.go` | the reader: three `GET` routes of Saga, with the member's own token |
| `model.go` | a model guard: the cost it is told at most, and asking under the ceiling |
| `guard.go` | what a pattern guard would do with a kept question or answer |
| `rule.go` | what a rule would change, and which fields of a past call are not known |

## Use

```sh
go test ./internal/pastcalls
```

## Depends on

`asmember` (the client that holds the token), `catalog` (reads the draft), `domain`, `driver`, `guards`, `places`, `rules`, `odin/pkg`. `app` imports it.

## Rules

- The caller is a signed-in member. A key and another application are refused, whatever they hold.
- Without Saga in the installation (`SagaOn`) both routes answer `404`: nothing is asked and nothing is recorded.
- The look is published before any content is read. If the queue does not take it, nothing is read.
- The token goes to the base address only, by `GET`, to three paths, without a redirect or a proxy.
- At most 4 tries run at once in one copy, and 2 of one member. Both routes share these places.
- One answer of Saga without content is a `403` for the whole try.
- No text, draft or token is in an answer, a log, an event or an error.
- What a trace does not hold is counted as not tried. It is never guessed, and today's values do not stand in.
- A model guard asks its model only under the ceiling the member named (`ceiling_credits`); without one its calls are counted and the answer says the most it can cost. Each request is a call of the member with a usage row of policy `trial`. Nothing of a try is stored, so nothing of it runs again.
- Nothing is counted before Saga gave this member content. Where no trace can tell, the answer is `403`.
- Only calls that Huginn sent count. A trace that cannot be read is counted as a trace.
- A `400` of Saga about the range is the member's `400` with the reason `longer_than_kept`. Any other is a `503`.
- `not_reached` counts the traces the try did not come to. `touched` counts whose the calls are: the ids are those
  Saga gave this member.
- A worker recovers its own panics: the call counts as `program_error`, and the log has the type and the place.
- The end of the time, and a member who leaves, stop a look in the middle of a text (`guards.Guard.Until`).

## Test

`go test ./internal/pastcalls`. That a try agrees with the gateway is tested in `internal/gateway`, and against
the real Saga in `internal/app`, both with `-tags=integration` and the development stack.

## Known limits

- The portal does not show these looks yet. The event is there.
- The text is the kept one, after the masks of its day: sizes are of that text.
- The wishes of a call are not kept, so a call that named its model by a wish is judged as if it had not.
- An installation without any trace answers `403`: nothing there can tell whether the member may read content.
- `TestPast_RealSaga` needs the repository of Saga beside this one, and uses what is committed there. Without it
  the test fails.
