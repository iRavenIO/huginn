# internal/guards

The guards of a call: reading a guard, looking at a text, and looking at an answer as it passes. The gateway, the try of a guard and the try on past calls (`pastcalls`) run the same functions.

## Files

| File | What it does |
|---|---|
| `guard.go` | reads a guard strictly, builds its detectors, and picks the guards of a call by the ids of its names, and those of a stage |
| `text.go` | one text: find, mask, refuse, flag; the arguments of a tool call, which stay JSON; the try |
| `until.go` | the end of a look: when the caller leaves or the time is over. The patterns run by a copy of the steps of `odin/pkg/detect`, which cannot be stopped; tests hold the two together |
| `scout.go` | reads each character of a stream once and tells which detectors need not run on the present window; `scout_test.go` holds that none is left out that would find something |
| `work.go` | counts the steps, for tests only |
| `fields.go` | where a body or an event of any door holds text; in the translated doors every string but the written list `fixed` |
| `answer.go` | an answer: `hold`, `chunk` and watching for guards that only flag |

## Use

```sh
go test ./internal/guards
```

## Depends on

`domain`, `driver`, `odin/pkg/detect`. `catalog` and `gateway` use it.

## Rules

- A guard that cannot be run, and a text that cannot be read, fail closed unless the guard only flags.
- A look that was stopped says nothing: whoever calls asks the context after it, and `Answer` gives `ErrStopped` or a refusal `not_in_time`.
- The work grows with the length of the text, never with its square. A new loop over finds, pieces or fields calls `step`, so that `work_test.go` sees it.
- `before_test.go` is the code from before the guards' work was made to grow with the text only. It is not to be changed: `same_test.go` compares the results.
- Nothing here logs, and no error or record holds a text.
- Later guards see the text as the earlier ones left it.

## Test

`go test ./internal/guards`. The doors are tried in `internal/gateway` with the development stack.

## Model guards

`model.go` holds what a model guard asks, how its answer is read and how a long text is cut. `Answer.Unjudged` gives a model guard what it has not judged yet, and `Answer` keeps the last piece back until the end where one could still refuse. The requests are made by `gateway` (`modelguard.go`) and, for the try, by `inspect`.

- Input guards are paid also when the guarded call then fails, for price, model or anything else.
- The pattern guards have 15 seconds for a question, and for each look at an answer (`gateway/looking.go`). For model guards there is no total bound, only 15 seconds for each request.
