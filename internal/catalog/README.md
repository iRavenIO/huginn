# internal/catalog

The service `catalog`: the admin routes of providers, models, routes, prices, names, rules and guards, the publication of the catalogue to the cache, and how a gateway follows it.

## Files

| File | What it does |
|---|---|
| `catalog.go` | the routes and their permissions; the steps of one write |
| `providers.go` | the routes of providers and drivers; a secret is sealed and never answered |
| `objects.go` | the routes of models, routes, prices and names |
| `rules.go` | the routes of rules: write, order and try |
| `guards.go` | the routes of guards: write, order and try |
| `draft.go` | a guard or a rule that is not saved, read and checked as a write would |
| `write.go` | `Write`: one write of the catalogue for another service (the meter uses it for ceilings and limits) |
| `publish.go` | `Publisher`: builds the document from the rows and writes it to the cache |
| `follow.go` | `Follower` and `Index`: the newest valid catalogue in a gateway's memory |
| `openapi_test.go` | the request bodies of the description are the fields that are read |

## Use

Run the unit tests.

```sh
go test ./internal/catalog
```

## Depends on

`domain`, `driver`, `store`, `odin/pkg`. `app`, `choose`, `gateway`, `inspect` and `meter` import it. The routes of health and of the test call of a provider are in `internal/inspect`.

## Rules

- Every write is validated, written only if nobody else wrote meanwhile, published and recorded. So a gateway never takes a catalogue that breaks a rule.
- An `Index` does not change once made, so one call sees one version.
- An `Index` never prints a secret.

## Test

`go test ./internal/catalog`. The routes are tried against the tables in `internal/app`. The integration tests need the development stack of [`odin`](https://github.com/iRavenIO/odin), cloned beside this repository (`../odin/dev/up.sh`). Without it they are skipped, and a skipped test is not a pass.

## Not finished

Nothing known. The try of a model guard is answered by `inspect`, which `app` gives to this service.
