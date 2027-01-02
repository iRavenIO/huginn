# Huginn

The model side of Odin: the gateway, the catalogue of providers and models, the meter and the jobs. An application calls one address with an API key or a user's token. Huginn picks a model and a provider, holds the cost against spending ceilings, sends the call and records what it used. It is for the people who run an installation and for the programs that call models through it.

Huginn is one part of Odin, a platform for one tenant that gives an application sign-in, a model gateway, traces, and each user's own encrypted data. What Odin does and how to install it is on [odin.iraven.io](https://odin.iraven.io).

## What it needs

- Go 1.27 to build.
- To run: rqlite (not for the gateway), the cache, the queue (NATS), a key service, an installation made by Odin, and for usage a trace store (ClickHouse).
- For the integration tests: the development stack of [`odin`](https://github.com/iRavenIO/odin), and the repository [`saga`](https://github.com/iRavenIO/saga), both beside this one.

## Build

```sh
make build        # go build ./..., then bin/huginn
go run ./cmd/huginn version
```

The `Dockerfile` makes the container: one program, no shell, the user 65532, a read-only file system. Only `catalog` and `meter` need a volume, for [the ledger](#what-goes-into-the-ledger). Its first lines show the command. `image_test.go` checks the file and that the program needs nothing of a system.

## Run

One program, one argument: `huginn gateway|catalog|meter|jobs|migrate|version`.

| Boot setting | Meaning |
|---|---|
| `ODIN_NAME` | required: the name of the installation in the stores it shares, 1 to 16 lower-case letters and digits, beginning with a letter. It never changes; `dev` is for a development stack only |
| `ODIN_BASE_URL`, `ODIN_TENANT_ID` | required |
| `ODIN_HUGINN_DB_URL` | rqlite; not needed by the gateway |
| `ODIN_CACHE_URL`, `ODIN_QUEUE_URL`, `ODIN_KEYSERVICE_URL` | required |
| `ODIN_KEYSERVICE_TOKEN_FILE` or `ODIN_KEYSERVICE_ROLE` | one of the two |
| `ODIN_HTTP_ADDR`, `ODIN_INTERNAL_ADDR` | default `:8080` and `:8081` |
| `ODIN_TRUSTED_PROXIES` | default 1 |
| `ODIN_LOG_LEVEL` | `debug` for more |

The object store (`odin.resource.object_store`, set in the console) must have an address that the callers reach: files are uploaded to it and fetched from it directly. With an address of the inside only, uploads fail.

Run `huginn migrate` before the services. Settings that an admin changes while it runs are declared in `settings.go`. The routes are in `openapi.yaml`.

`meter` is not ready (`/readyz`) while its trace store answers and lacks tables; it makes them itself meanwhile. A store that is not set up or does not answer changes nothing.

An installation without Saga (the list `products` of the published entry `odin:install`) sends no trace, and the tries on past calls answer `404`. Usage is recorded as before.

## Limits and alerts

A call is counted against the limits of the installation, its user and its key (`429 rate_limited` with `Retry-After`), and each request against the provider's own limits. Every count is in the cache. When the cache does not answer, a call is refused with `503 meter_unavailable`: nothing runs uncounted. If it stops answering while a call runs, the call's place among those in flight ends by itself after 2 minutes, the tokens of its answer are not added to that minute (a provider keeps the estimate), and its cost waits in memory to be settled.

An admin can raise a ceiling until a time (`POST /huginn/v1/ceilings/{id}/raise`, at most 31 days; `DELETE` ends it), and `GET /huginn/v1/ceilings/{id}/spending` says who filled its present window.

A caller with the right `huginn.ceiling.run` can bound one run of an agent: it sends the tag `odin-tag-run` and the header `odin-run-ceiling: <credits>` with the first call. Every later call of that user (or of that key, when it names none) with the tag is held against the amount too, until 24 hours after the last one. The first amount holds. A call without the tag is outside it. A call that sends the header without the right is refused with `403`, and is never served without a ceiling.

Every answer to a call of such a run says what holds, also a refusal, an answer from the cache and a stream before its body: `odin-run-ceiling-in-force: <credits>` and `odin-run-ceiling-left: <credits>`, which is the ceiling less what the run has spent and what its calls hold now, this one included. What a model guard asks counts too.

If the cache loses its data, the ceiling of each run that called in the last 24 hours comes back from the records of usage, with what the run has spent. Until then a call of a run is refused with `503 meter_unavailable`. This needs the trace store, as every rebuild does. A run whose only work in those 24 hours was a job that still waits has no record from that time: the job brings the amount back, and the count starts anew with what the job costs.

Ceilings raise `huginn.ceiling.warn` and `huginn.ceiling.reached`, and a route without a price `huginn.price.missing`, each with the id of the thing.

## A run with a credential of its own

A service that runs agents asks Heimdall for a credential for one run of one user (`POST /heimdall/v1/run-credentials`). The doors take it when it holds `huginn.call`.

- The call is counted for the user, and its row of usage names the user and, as `client`, the service. A rule sees it as a key of the user (`user_key`), with the user's role, groups and attributes of now.
- The ceiling of such a run belongs to the run itself and not to the tag `odin-tag-run`: a run and the runs that it started spend from one ceiling, whatever tag they send. To make it with `odin-run-ceiling`, the credential needs `huginn.ceiling.run`.
- No other route of Huginn takes such a credential.

### The frame of a run

The service that begins a run can fix what the run may use, and the run cannot change it. It sends `PUT /huginn/v1/runs/{run}/frame` before the run starts, with a key that has the scope `huginn.ceiling.run` and belongs to the key client with which it asked Heimdall for the credential:

```json
{ "credits": 50000, "only": ["anthropic/*", "local/*"] }
```

- **It holds for the run and for every run that it started.** They share `credits`, and no route serves them that `only` does not name. A pattern is `<name of the provider>/<slug of the model>`, and `*` stands for any text. When no route is left, the call is refused with `503 model_unavailable`, `details.reason: "frame"`.
- **The first frame holds.** The same one again gets `200`, and another one `409 frame_fixed`. So does a call that sends `odin-run-ceiling` with another amount than the frame has.
- **It outlives the cache.** It stands in the database and goes 30 days after the last call of the run.
- `GET` on the same address tells the frame, what is spent and held, and the cost of each model. The user of the run may read it too.

A run without a frame is bounded by the header `odin-run-ceiling`, as above, or not at all. Whoever wants no run without a frame gives its credential no `huginn.ceiling.run`.

## What goes into the ledger

[Vör](https://github.com/iRavenIO/vor) keeps sealed records of who did what. Where it is installed, Huginn tells it of the acts below. Where it is not, Huginn keeps nothing in its place.

| Act | When | What it says | Who sends it |
|---|---|---|---|
| `frame.fixed` | before and after | the run, the key client that began it, the ceiling, the models | `meter` |
| `frame.reached` | after, once for each run | the run and its ceiling, which refused a call | `meter` |
| `run.used` | after, when a run has made no call for 24 hours | calls, tokens and credits, in all and by model; at most 64 models by name | `meter` |
| `provider_key.changed` | before and after | the provider, and whether its key was stored, changed or removed | `catalog` |

- No record holds a key or anything that a call said.
- **An act that is told before it happens is refused when it cannot be recorded**: `503 act_not_recorded`. While Vör is away the records wait on the disk, up to `huginn.ledger.waiting` (100,000).
- A first record without a second means that nobody knows how the act ended.
- `frame.reached` and `run.used` are for runs with a frame. A run that goes on after its `run.used` gets another one with the new sums. The sums come from the trace store, so they wait while it is down.

Each copy of `catalog` and `meter` is a sender of its own and needs:

1. a folder of its own that outlives it and that the user 65532 can write: `ODIN_VOR_DIR`, or `/var/lib/odin/vor`;
2. a key with the scope `vor.send` in a file: `ODIN_VOR_TOKEN_FILE`, or `/var/run/odin/vor.token`;
3. `ODIN_VOR_URL`, when Vör is not reached at `ODIN_BASE_URL`;
4. somebody who approves the sender `huginn` in Vör.

## A key that acts for a user

An installation key with the scope `act_for_user` names a user in the header `odin-user`. The call is then bound to that user: the ceilings of the user and of their groups apply, the key sees the names the user sees, and rules see the user's role, groups and attributes. The role gives the key no permission. Heimdall publishes a record of each active user; without one the call is refused with `403 forbidden`. A key that names no user sees every name.

## The trace of a call

A call joins a trace with `Odin-Trace-Id` and `Odin-Parent-Id`. Without both, the standard header `traceparent` (W3C Trace Context) does the same, so a call of a program that uses OpenTelemetry stands under its span. A header without the right form is ignored, and the call goes on. Nothing of a trace is sent to a provider, and the sampled flag does not change what is kept.

## Refused calls

A rule holds however a model is asked for: by its slug it is judged for every name that holds the model, and a user's own key has the role, groups and attributes of its user for the rules alone. A signed-in user's token may leave attributes out; a rule that reads one then takes them from Heimdall's published record, and without the record the call is refused with `403 forbidden`.

A call that a rule, a guard, a ceiling, a limit or the lack of a model refuses is recorded and traced, without its question. Floods are counted as one record a minute for each key, name and code (`stands_for`). `GET /huginn/v1/usage` gives `refused` next to `calls`.

## Sending a refused call again

Huginn tries again by itself and goes on to other providers. So every refusal at an address that a provider's library calls says whether it helps to send the same call again. The body of a refusal and its status are as they were.

| Header | Values |
|---|---|
| `odin-retry` | `no`: the call will be refused again. `yes`: send it again at once. `after`: send it again after the seconds of `Retry-After`, which is then always there |
| `odin-tried` | how many tries at providers this call made. An answer that is no refusal has it too |
| `odin-tried-others` | `1` when more than one route was tried |

| Refusal | `odin-retry` |
|---|---|
| a bad request, an unknown name, no right, a rule, a guard, a missing price, a need that no route meets | `no` |
| a ceiling | `after` when its window ends within a day, else `no`; `no` for the ceiling of a run |
| a limit a minute, calls at once | `after` |
| a store, the meter or the queue does not answer | `after`, 1 second |
| every route failed or is left out after faults | `after`, with the time until the first of them is asked again |
| a provider's own refusal, passed on as it is | `no` for a status from 400 to 499 but 408 and 429, else `after`, with the provider's own seconds |
| the body did not arrive whole or in time | `yes` |

When a stream has begun, its headers are gone. Then the last event holds the same in the `details` of its error: `retry`, `retry_after`, `tried` and `tried_others`. Every door with streams has that place. Only a compressed stream has no such event: it is cut.

The record of a refused call has `retry` and `tries`, and its trace has `retry` among its facts (`meta`).

## Another application

An application that signed a user in calls the gateway with that user's token when it was granted `huginn.call` (the admin puts the scope in the application's client, and the user agrees on the consent page). The call is counted for the user, under the ceilings of the user and of their groups, and recorded with the application's client id. Besides the gateway it reaches `usage/me`, with the user's own amounts, and no route of the panel.

## Scripts of other origins

The gateway opens these routes to the origins that the clients of the installation list: `POST /huginn/v1/chat/completions`, `POST /huginn/v1/responses`, `POST /huginn/v1/embeddings`, `POST /huginn/v1/messages`, `POST /huginn/p/{driver}/{path...}` and `GET /huginn/v1/models`. No other route is open.

Before you list an origin: the page's script must use the signed-in user's token. A key in a page can be read by anybody who opens it. An installation key there gives every visitor the calls of the installation; one with `act_for_user` lets a visitor call as any user. The gateway cannot tell a key in a browser from one on a server.

A page sends the user's token in `authorization`; `x-api-key` is not allowed from a page. In the two usual libraries:

```js
new OpenAI({ baseURL: "https://<installation>/huginn/v1", apiKey: userToken, dangerouslyAllowBrowser: true })
new Anthropic({ baseURL: "https://<installation>/huginn", authToken: userToken, apiKey: null, dangerouslyAllowBrowser: true })
```

The library calls its option "dangerous" because of keys; a user's token that lives a short time is what belongs here. Anthropic's library calls the route of the Messages format, `/huginn/v1/messages`.

Which headers a script may send and read is in the package `httpx` of `odin`. A header that is not listed there is refused by the browser. `odin-run-ceiling` is not listed: a service or a program bounds a run, not a page.

## Test

```sh
make check        # format, go vet, staticcheck
make test         # unit tests
make itest        # with the development stack
make openapi      # the description against the code
```

The integration tests need the development stack of [`odin`](https://github.com/iRavenIO/odin), cloned beside this repository (`../odin/dev/up.sh`). Without it they are skipped, and a skipped test is not a pass.

## When something fails

One test for each row of this table. The `TestRow_` tests run the real programs and take a store away through a proxy in the test; the stack itself is not touched. They need an address of this machine in a private network, for the fake providers.

| If | Test |
|---|---|
| The cache does not answer | `TestRow_TheCacheDoesNotAnswer`, `TestCall_CacheStopped_503` (`meter_unavailable`) |
| The cache was emptied | `TestRow_TheCacheWasEmptied` |
| rqlite has no leader | `TestRow_RqliteHasNoLeader` |
| The key service is down | `TestRow_TheKeyServiceIsDown` |
| The queue is down | `TestRow_TheQueueIsDown`, `TestQueueDown_BuffersThenRefuses` (the limit) |
| A gateway stops while the queue is down | `TestRow_AGatewayStopsWhileTheQueueIsDown`, `TestStop_TriesAgainWhileThereIsTime`, `TestStop_ParksWhatTheQueueDidNotTake`, `TestStop_TellsWhatIsLost`, `TestCompare_AParkedRecordIsNotTakenBack`, `TestUsage_EventTwice_OneRow` |
| ClickHouse is down | `TestRow_ClickHouseIsDown`, `TestRebuild_WaitsWhileClickHouseDown` |
| A provider is down | `TestRow_AProviderIsDown` |
| The object store is away | `TestRow_TheObjectStoreIsAway` |
| The response cache cannot be read or written | `TestCache_UnreachableOrUnreadableIsAMiss` |
| Pattern guards are not done in their time | `TestInput_OutOfTime`, `TestOutput_OutOfTime`, `TestOutput_SlowLookIsRefused` |
| A model guard cannot judge | `TestModelGuard_OnError_allow`, `TestModelGuard_OnError_refuse`, `TestModelGuard_UnreadableAnswer` |
| The `jobs` copies stop, or the cache was emptied, while a job runs | `TestJob_HoldOutlivesTheJobsService`, `TestJob_HoldComesBackAfterTheCacheWasEmptied` |

## Directories

| Folder or file | What it holds |
|---|---|
| [`cmd`](cmd/README.md) | the program |
| [`internal`](internal/README.md) | the code |
| [`migrations`](migrations/README.md) | the tables |
| `settings.go` | the settings and the embedded migrations |
| `openapi.yaml` | the description of the routes |
| `catalogue_*_test.go` | each write of the catalogue raises its version once |

## Status

- Built: the catalogue's routes; the gateway's doors for OpenAI-compatible providers, Anthropic, Gemini and MiniMax, with five ways of choosing a route; the meter with ceilings, limits and usage.
- Built also: limits of requests and tokens a minute and of calls at once, the providers' own limits a minute, and the alerts of ceilings and missing prices.
- Built also: rules, with their routes, and the tags of a call ([`internal/rules`](internal/rules/README.md)). A rule can lead callers to a name that they may not ask for themselves; the answer shows the asked name.
- Built also: the wishes per call.
- Built also: pattern guards on the input and the output of every door, with their routes ([`internal/guards`](internal/guards/README.md)).
- Built also: model guards: a guard that asks a model, paid like any call.
- Built also: the answer cache of the names that have it on ([`internal/respcache`](internal/respcache/respcache.go)).
- Built also: files (`/huginn/v1/files`), uploaded to and fetched from the object store directly ([`internal/jobs`](internal/jobs/README.md)).
- Built also: jobs (`/huginn/v1/jobs`), the calls whose result comes later: a batch at `anthropic`, a video at `minimax`.
- Built also: a guard or a rule tried on past calls before it is saved ([`internal/pastcalls`](internal/pastcalls/README.md)). Not finished: the portal does not show these looks yet.

## Read next

[`internal/gateway`](internal/gateway/README.md) for the path of a call, then [`internal`](internal/README.md) for the other packages.

## Licence

Apache License 2.0. See [LICENSE](LICENSE).
