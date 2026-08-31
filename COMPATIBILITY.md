# Compatibility contract

The replacement is complete only when the standalone Go binary satisfies every
gate in this document against the same PostgreSQL database and the reference
Electric sync-service revision recorded by the test run.

The current oracle revision is pinned in [UPSTREAM.md](UPSTREAM.md). A feature
being present in Go is not sufficient to close a gate; the corresponding
differential and cross-runtime fixture must pass.

Opaque values such as shape handles, request IDs, cursors, ETags, and timing
metadata may differ. HTTP status, required headers, cache semantics, schemas,
ordered log operations, offsets, transaction IDs, and final materialized state
must be equivalent.

## Gate A — unchanged clients

The differential suite must run, without patches or Go-specific configuration:

- `@electric-sql/client` ShapeStream and Shape;
- `@tanstack/electric-db-collection`;
- the Electric Elixir client in HTTP mode; and
- a raw HTTP protocol oracle for headers and error cases.

Required scenarios include snapshots, long polls, all change operations,
transaction boundaries, every offset and handle state, conditional caching,
GET/HEAD/POST/DELETE/OPTIONS, JSON and SSE live modes, PostgreSQL type
encodings, identifiers, partitions, replica identities, schema changes,
low-privilege mode, and all documented error responses.

Passing means the existing clients reach the same materialized state and
observe equivalent control messages without detecting which server they used.

## Gate B — environment and process interface

Every environment variable consumed by the reference `config/runtime.exs`
must be classified as behaviorally supported, an explicit BEAM-only no-op with
no observable effect, or a migration-blocking startup error.

The following interfaces are immutable:

- database URL precedence and validation;
- port, secret/insecure, cache, timeout, storage, TLS/TCP, and replication
  configuration;
- `/app/bin/entrypoint start` container startup;
- `/v1/health` Docker health checking;
- writable `/app` and `./persistent` defaults; and
- SIGTERM shutdown without acknowledging unflushed WAL.

## Gate C — on-disk compatibility

Compatibility is bidirectional for PureFileStorage version 1 and the ShapeDb
SQLite schema:

- Go resumes caches written by Elixir without a resnapshot;
- Elixir resumes caches written by Go without cleanup or repair;
- active/read-only instances agree on the committed boundary in either
  language combination;
- torn writes trim at the same persisted transaction boundary; and
- compaction output remains readable in both directions.

Covered formats include the nested shape layout, Erlang external-term metadata,
snapshot chunks, binary logs, chunk/key/action indexes, compaction generations,
boundary metadata, and ShapeDb lifecycle/dependency state.

`internal/storage/electricv1` currently implements checked codecs for the
directory layout, ETF metadata decoding, snapshots, logs, chunk indexes, and
key indexes. Runtime persistence, action files, ShapeDb, and cross-runtime
fixtures remain blocking work.

## Current blocking gates

- ShapeDb v4 and PureFileStorage v1 are not connected to the live manager.
- Subquery reconciliation produces correct materialized rows but not the
  reference move-in/move-out tag and control-message sequence.
- Dynamic publication management, schema reconciliation, low-privilege mode,
  admission control, and multi-node read-only operation are not complete.
- The Go service's real-PostgreSQL snapshot, WAL, subset, SSE, subquery, health,
  shutdown, and slot-restart integration gate passes. The pinned-reference and
  unchanged-client differential suites are not yet implemented.
- The Docker build, Compose startup, and in-image healthcheck gate is wired in
  CI. This local sandbox blocks containerd's mandatory Unix socket and `/proc`
  access, so the Docker half cannot execute locally.

## Gate D — advanced shapes

The differential suite must cover PostgreSQL expression semantics and casts,
indexed equality/inclusion/subquery predicates, DNF plans, affected-column
routing, ordered/limited/offset subsets, dependency layers, nested subqueries,
move-in/move-out tags, buffering, and schema reconciliation.

## Definition of done

- No reference-supported request returns a Go-only `501`.
- Every unchanged-client differential test passes.
- Cross-runtime disk fixtures pass in both directions, including crash cases.
- Restart, reconnect, and replication-slot retention tests pass.
- The steady replication path has bounded memory and no per-row SQL lookup.
- No environment variable or observable behavior remains unclassified.
