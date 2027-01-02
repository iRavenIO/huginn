# gateway

The path of a call: a caller's request comes in at one of the doors, is priced, held against the ceilings, sent
to a provider and answered, and the cost is settled. After that the trace of the call is sent to Saga, the
product that keeps traces.

## Files

| File | What it does |
|---|---|
| `gateway.go` | the gateway itself: routes, admission, sending what waits, stopping |
| `call.go` | one call: reading it, resolving the name, refusing, the record of usage |
| `send.go` | holding, trying the candidates, passing the answer to the caller |
| `guard.go` | the guards of a call: the input (step 7), the output (step 13) and keeping a held stream alive |
| `looking.go` | the time the pattern guards may look: 15 seconds for a question, and for each look at an answer; never longer than the call lives |
| `health.go` | what a try told about its route, the split counters, and clearing alerts when the thing is gone |
| `retry.go` | whether a refused call may be sent again: one table, and the headers that say it |
| `limits.go` | the limits of a call and of its provider, and the alerts of ceilings and prices |
| `run.go` | the ceiling of one run, by the credential of a run or else by the tag `run`, the header `odin-run-ceiling`, and the two headers that tell it back |
| `trace.go` | the level of a call, the record sent to Saga, its bounds |
| `media.go` | lifting pictures, sound and video out of the content and storing them |
| `try.go` | what a call would get: what a try notes on its way, and what can be said for certain |
| `tryroute.go` | the route of a try, in the service `catalog`: who may, what may be asked, the record of it |
| `trykey.go` | what the door says to the key of a try: Heimdall tells of a named key, the reader of credentials judges it |

## A try

A try is a `call` with `trial` set. It goes through `decide`, the one list of steps up to the holding, and
through `build`, which makes the request to a provider. So whoever adds a step or changes one changes both. A
new write on that path needs a look at `trial`: `TestTry_WritesNothing` compares every key of the cache and its
end before and after. What is not run (a guard's model, a look into the answer cache, the provider) is named in
`depends_on`, and the outcome is `unknown` wherever it could decide. So is an address that may not be reached.

A key is judged by `credential.Verifier`, as at the door, over a cache that holds the one record. Never write a
check of a key beside it: `TestTryKey_SameAsTheDoor` sends the same keys through both. A named key is read with the
member's own token (`internal/asmember`), and when Heimdall does not tell, the outcome is `unknown`.

The answer holds no text of the question. A refusal's `field` or `feature` is repeated only when it is a word of
`placesSaid` in `try.go`: a driver that names a new feature adds its word there, or the detail is left out.

## The trace

After a call that had a hold is settled, one command `odin.cmd.saga.trace` is published. A call refused before
it had a hold has no trace.

The level is `off`, `facts` or `content`. It comes from Saga's published settings entry
`odin:settings:saga`, which the gateway reads every second and never writes: `saga.capture`, then the entry of
`saga.capture.names` for the name asked for. The header `odin-trace` can only lower it. An entry that is missing
or cannot be read means `facts`.

Without Saga in the installation (`Config.SagaOn`, asked every second) the level is `off` for every call: no message
is sent, nothing is held, and nothing counts as dropped. It is so too until the first answer is had. When the cache
does not answer, the last answer stays.

At `content` the request and the bytes sent to the caller go with it. A `data:` address, a binary body, a file of
a multipart form and the pieces of a streamed sound are stored under `<tenant>/saga/media/<sha256>` and replaced
by `odin-media://<sha256>/<type>`. What cannot be kept becomes `[media not kept]` with a `media:` note in `cut`.

Bare base64 is a file only where a documented format puts one (`resolve` in `media.go`): a `source` of the type
`base64`, `input_audio`, `file_data`, `b64_json`, a made sound, and the made pictures of the responses format.
The type is the one the document names, or for a made picture the request's `output_format`, else PNG.

The gateway asks providers for plain answers. If one comes compressed all the same, the caller gets it as it is
with its `Content-Encoding`, the call is settled by the estimate (`estimated` in its record), and the trace holds
no output and the note `unreadable:output`, since no mask could read it. The model's name is not replaced in it.
A compressed refusal is opened (gzip) so that the provider's key can be taken out, and is sent plain; in another
encoding the gateway's own error stands in its place.

## Rules, and why

| Rule | Why |
|---|---|
| The trace never delays or fails a call; a panic in it is caught | a call matters more than its record |
| 30 seconds for a trace, 20 of them at most for its files | a store that does not answer must leave time to publish |
| 256 traces with content under way, 256 MiB held, 96 MiB of one answer. With no room, the facts go alone with `media:memory` in `cut` | bounded memory, and the cost of a call is not lost with its content |
| A user and a key have at most a quarter of the 256 MiB and of the 256 places each | one caller cannot take the content of the others |
| 1024 traces without content under way; past that a trace is dropped and counted in `huginn_trace_dropped_total` | facts are bounded too |
| The tags are read once (`rules.ReadTags`); more than 8, another name or a value over 64 characters refuses the call with `400` naming the header | rules, usage and trace see the same tags |
| A tag that holds a credential of the call or an email address is left out of usage and trace, as is a URL below the level `content`; rules see every tag | a fact never holds a secret or an address |
| The wishes (`odin-policy`, `odin-model`, `odin-provider`, `odin-no-fallback`) need `huginn.route.override`; a model outside the chain also `huginn.route.any_model` | without it a slug that exists and one that does not answer alike |
| `huginn.route.same_model` opens `odin-model` alone, and only for a model of the chain of the name | a run of an agent stays with the model that served it, without the right to choose a route |
| A call with `odin-cache: no-store` or a wish, tools, state at the provider or a key twice in its body is neither answered from the cache nor kept | its answer depends on more than the key holds |
| The key hashes what the guards, routes and providers say, not the catalogue's version | an unrelated change keeps the entries, and no change that matters is missed |
| An answer is kept only when it reached its caller whole, with status 200, and no guard let anything through by `on_error` | a hit must be as good as the call it stands for |
| An error of the cache is a miss, or an answer that is not kept | the cache never fails a call |
| The name a rule gives is not checked for who may see it, and the answer shows the asked name | the rule is the decision of somebody who may write names |
| A file written for a record that is not published stays | files are named by their hash, so another record may name the same one, and the gateway cannot tell. Saga's sweep removes files older than a day that no row names |
| Nothing of a request or an answer is held at `facts` or `off` | what is not held cannot leak |
| A side is sent with 4 KB more than `saga.content.max_kb` and named in `cut` when cut | Saga drops the last 4 KB of a cut side |
| The encoded record stays under 1 MiB less 16 KiB | the queue's largest message |
| The caller's credential, the secrets of the providers tried and, in an error, their addresses are taken out of the text | they are never content |
| Stopping waits for open traces within the time to settle, then ends them | the service stops in time |

## Depends on, and used by

It reads the catalogue (`internal/catalog`), the drivers (`internal/driver`) and the counters
(`internal/meterkeys`), tells alerts with `internal/alerts`, and publishes on the queue of `odin/pkg/queue`. It chooses with `internal/choose`, keeps health with `internal/health` and cached answers with `internal/respcache`. Traces also need the cache (Saga's
entry) and the object store (`odin.resource.object_store`, `odin/pkg/blob`). `internal/app` builds it. Saga reads
what it publishes.

## Testing

```sh
GOWORK=off go test ./internal/gateway/
GOWORK=off go test -race -tags=integration ./internal/gateway/   # needs the development stack
```

## The answer cache

Step 8 (`cache.go`) runs after the input guards. A hit is written back as stored: nothing is held or sent to a provider, its usage record has `cached = 1`, no credits and `saved_credits`, and its trace repeats the flags of the answer. The entries are kept by `internal/respcache`; only there is content kept, and it is never logged.

## Guards

Step 7 (`guard.go`) runs the input guards and puts the masked body in place of the one received. Step 13 gives the answer to `guards.Answer` as it arrives, and writes what it gives back. Nothing of a held answer is written before its end; a held stream gets `102 Processing` every 15 seconds. A refused answer is settled like any other. A call by a model's slug, or a wish outside the name's chain, also has the guards tied to every name that holds the model. Text that may not be changed (signed blocks, names and values of a tool definition) refuses with `not_maskable` where a mask finds something.

A model guard (`modelguard.go`) makes a call of its own for the same caller through steps 9 to 14, with no rule, guard, cache or trace, and a usage record of door `guard`. A full ceiling refuses the guarded call whatever `on_error` says; its tokens count in the caller's tokens a minute. Put a mask before a model guard: it sees the text as the guards before it left it.

## Not finished

- An alert that the queue does not take waits in memory; if the service stops before it goes, it is lost.
- No door takes a multipart upload or answers with a binary body yet. Their lifting is tested on its own and is
  not reached by a call.
- The object store keeps a file as `application/octet-stream`: the shared `blob` package takes no type.
