# rules

The rules of a call and the reading of its tags. The gateway and
`POST /huginn/v1/admin/rules/try` run the same functions.

| Function | Does |
|---|---|
| `Parse`, `Compile` | read a rule and check its fields, operators and the types of its values |
| `Facts` | the fields of a call that a rule may look at |
| `Evaluate`, `Match` | the first rule whose conditions all hold |
| `Judge`, `EvaluatePast` | the same for a past call, some of whose fields are not known: no guess, but the field that leaves it open |
| `Holding`, `Aliases` | the other names a call by a model's slug is judged for |
| `NeedsRecord`, `NeedsAttrs` | whether a rule reads the role or an attribute, or an attribute, of a user |
| `ReadTags` | the headers `odin-tag-<name>`: at most 8, names of `a-z0-9_`, values of at most 64 characters |

## What to know

- A rule can lead callers to a name that they may not ask for themselves: `use_name` is not checked for
  `visible_to`. The answer shows the asked name. Give `huginn.names.write` with that in mind.
- A rule that cannot be read, such as one with a field of a newer version, matches nothing and stops no call.
- For a rule, an installation key that names a user has `caller` = `key` (the usage record says `user_key`). Its
  `user.role`, `user.groups` and `user.attr.*` are those of the user's published record.
- A user's token leaves its attributes out when they would make it too long, and does not say so. So where a rule
  reads an attribute and the token holds none, the gateway takes them from the published record, and refuses the
  call without one.
- A user's own key has the `user.*` fields of its user. Where a rule reads the role or an attribute and the record
  is not there, the gateway refuses the call.
- The catalog service refuses `in` and `not_in` on a true or false field at a write; one stored before matches as it did.
- The native door of a driver that does not report tools or images gives `has_tools` and `has_images` as false.

## Depends on, and used by

`internal/domain`. `catalog` and `gateway` import it.

## Test

`go test ./internal/rules`
