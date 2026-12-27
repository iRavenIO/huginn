# internal/xlate

Translation between the doors and the drivers.

## Files

| File | What it does |
|---|---|
| `messages_to_chat.go` | adds the door `anthropic_messages` to a driver that speaks a chat, and translates its answers |
| `messages.go` | a Messages request as a chat |
| `chat.go` | reads a chat strictly, for the drivers that translate it |
| `chatout.go` | writes the answers of a chat |
| `fields.go` | reads an object member by member and refuses what is left |
| `messages_test.go`, `testdata/` | tests and request and answer pairs |

## Use

```sh
go test ./internal/xlate
```

## Depends on

`driver`. `app`, `driver/anthropic` and `driver/gemini` use it.

## Rules

- Names are matched exactly. A field that is not translated is refused with `invalid_request` and `details.feature`.
- Messages takes these and changes them:
  - `cache_control`, wherever it stands, is accepted and left out: it is a wish about price, not about the answer.
  - `thinking` of type `disabled` is accepted and left out.
  - A tool result with `is_error: true` is accepted; its text begins with `Error: `, so that the model learns of it.
- Messages refuses any other `thinking`, blocks of thinking in the history, `top_k`, documents, server tools, a tool result that holds a picture, and a tool result after other content of the same message. `details.feature` names the field or the kind of block.
- A chat refuses `n` above 1, `response_format` other than text, `logit_bias`, `seed`, `reasoning_effort`, `functions`, audio, a participant's `name`, a picture detail other than auto, `strict` tools and a system message after the conversation began.
- A translated answer of a chat keeps no `reasoning_content`, and `stop` always becomes `end_turn`.

## Test

`go test ./internal/xlate`.

## Not finished

The door `openai_responses` is served only by the drivers that have it themselves.
