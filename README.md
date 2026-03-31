# VortexDB

A distributed key-value store written in Go.

## Running

```bash
go run ./cmd/server
```

## Architecture

- `internal/vault/` — Storage engine
- `internal/transport/` — Network layer
- `internal/consensus/` — Raft consensus
- `pkg/client/` — Go client library
