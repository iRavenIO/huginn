# internal/ledger

Tells Vör of what Huginn did. The acts are in the [README of the repository](../../README.md#what-goes-into-the-ledger). `ledgertest` has a ledger for tests, and the record that an event becomes.

Used by `internal/meter` (`told.go`, `frames.go`) and `internal/catalog` (`providers.go`). `go test ./internal/ledger` needs nothing else.
