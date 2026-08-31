# Integration verification

Verified on 2026-08-31 with Go 1.23.12 and PostgreSQL 16.15 configured with
`wal_level=logical`.

## Executed locally

```text
make check
  go test ./...  PASS
  go vet ./...   PASS
  go build ./cmd/electric-sync  PASS

ELECTRIC_INTEGRATION_DATABASE_URL=postgres://postgres@127.0.0.1:55432/postgres?sslmode=disable make integration
  container-style healthcheck                         PASS
  snapshot and filtered WAL transaction               PASS
  ordered subset snapshot                             PASS
  SSE snapshot framing                                PASS
  subquery dependency reconciliation                  PASS
  logical slot resumes after process restart          PASS
```

The integration test starts the compiled production binary, creates an
isolated schema/publication/logical slot, exercises the HTTP API against real
PostgreSQL WAL, restarts the process with the same slot, and cleans up its
database objects.

The local workspace does not expose `/proc` or permit Unix-domain sockets, so
a Docker daemon cannot start here even when supplied as a static binary. The
CI `postgres-and-docker` job runs the same PostgreSQL gate after building the
actual Dockerfile, waiting for the Compose health checks, and invoking
`/app/bin/entrypoint healthcheck` inside the image.

## Defects found by this gate

- Corrected the logical-replication startup handshake so the service enters
  PostgreSQL CopyBoth mode instead of waiting for the stream to end.
- Corrected zero-based primary-key positions returned by PostgreSQL's
  `int2vector`; rows no longer collapse onto a shared `/_` key.
- Applied subset filters, ordering, limits, and offsets to typed values before
  converting result values to Electric's string wire representation.

This is an implementation integration result, not a claim that the full
cross-runtime differential contract in `COMPATIBILITY.md` is complete.
