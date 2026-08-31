# Electric Sync Service in Go

This standalone repository targets full behavioral compatibility with the
Electric Elixir sync service pinned in [UPSTREAM.md](UPSTREAM.md). Existing Electric clients, deployment
configuration, Docker invocation, persisted caches, subqueries, and advanced
shape filtering are compatibility requirements.

It implements an end-to-end, single-node path:

1. create or reuse a PostgreSQL `pgoutput` publication and logical slot;
2. take a repeatable-read snapshot of a single-table shape;
3. replay WAL changes committed while that snapshot was being read;
4. materialize subsequent inserts, updates, and deletes per shape; and
5. expose snapshots and live logs through the Electric v1 HTTP protocol.

The current code is the runnable compatibility foundation, not yet a production
replacement. The release gate is defined in [COMPATIBILITY.md](COMPATIBILITY.md).

## Run it

PostgreSQL must have `wal_level=logical`. The configured role must be able to
create a publication and a logical replication slot.

```bash
go test ./...
go build ./cmd/electric-sync

DATABASE_URL=postgres://postgres:password@localhost:5432/electric \
ELECTRIC_INSECURE=true \
./electric-sync
```

Run the real PostgreSQL logical-replication gate with:

```bash
ELECTRIC_INTEGRATION_DATABASE_URL='postgres://postgres:password@localhost:5432/electric?sslmode=disable' \
make integration
```

The database must have `wal_level=logical`. See
[INTEGRATION_RESULTS.md](INTEGRATION_RESULTS.md) for the scenarios and latest
recorded run.

Or run the self-contained development stack:

```bash
docker compose up --build
```

Then create a table and request its shape:

```bash
curl 'http://localhost:3000/v1/shape?table=items&offset=-1'
```

The initial response contains insert records followed by a `snapshot-end`
control record. Continue from the returned `electric-handle` and
`electric-offset` headers:

```bash
curl 'http://localhost:3000/v1/shape?table=items&handle=HANDLE&offset=0_0&live'
```

## Configuration

| Variable | Default | Purpose |
| --- | --- | --- |
| `DATABASE_URL` | required | Logical replication connection |
| `ELECTRIC_POOLED_DATABASE_URL` | deprecated query URL, then `DATABASE_URL` | Snapshot and lookup pool |
| `ELECTRIC_QUERY_DATABASE_URL` | `DATABASE_URL` | Deprecated pooled URL fallback |
| `ELECTRIC_SECRET` | none | Shape API secret |
| `ELECTRIC_INSECURE` | `false` | Allow startup without a secret |
| `ELECTRIC_PORT` | `3000` | HTTP port, compatible with the Elixir service |
| `ELECTRIC_HTTP_ADDR` | `:<ELECTRIC_PORT>` | Optional full listen address |
| `ELECTRIC_REPLICATION_STREAM_ID` | `default` | Existing publication/slot suffix |
| `ELECTRIC_REPLICATION_PUBLICATION` | `electric_publication_<stream>` | Explicit override |
| `ELECTRIC_REPLICATION_SLOT` | `electric_slot_<stream>` | Explicit override |
| `ELECTRIC_STORAGE_DIR` | `./persistent` | Existing persistent-data root |
| `ELECTRIC_STORAGE` | `fast_file` | Existing `memory`/`fast_file` selector |
| `ELECTRIC_CACHE_MAX_AGE` | `60` | Existing response cache age |
| `ELECTRIC_CACHE_STALE_AGE` | `300` | Existing stale response age |
| `ELECTRIC_LONG_POLL_TIMEOUT` | `20000` | Long-poll duration in milliseconds |
| `ELECTRIC_MAX_LOG_ENTRIES` | `100000` | Per-shape and snapshot-race history bound |
| `ELECTRIC_ENABLE_INTEGRATION_TESTING` | `false` | Enable `DELETE /v1/shape` |

The default publication and slot names match the reference service. Never run
both services against the same logical slot concurrently; differential tests
must override one service's stream ID.

## Supported protocol surface

- `GET`, `HEAD`, and `POST /v1/shape`
- `DELETE /v1/shape` when explicitly enabled
- `OPTIONS /v1/shape` and Electric CORS headers
- `GET /v1/health`
- secret authentication through `secret` or legacy `api_secret`
- opaque shape handles and `-1`, `now`, `tx_op`, and `tx_inf` offsets
- snapshot records, `snapshot-end`, `up-to-date`, and `must-refetch` controls
- `electric-handle`, `electric-offset`, `electric-schema`,
  `electric-up-to-date`, `electric-has-data`, `electric-cursor`, and ETag headers
- single-table shapes with `where`, positional `params`, `columns`, and
  `queryable_columns`, `replica=default|full`, and `log=full|changes_only`
- repeatable-read subset snapshots with metadata, filters, parameters,
  ordering, limit, and offset
- live SSE framing, keep-alives, and bounded stream duration
- nested SQL subquery result correctness through post-commit PostgreSQL
  reconciliation
- insert, update, delete, primary-key change, TRUNCATE invalidation,
  long-poll, and transaction IDs
- PostgreSQL value encoding as strings, matching Electric client expectations

`where` is evaluated by PostgreSQL. Ordinary shapes refresh affected keys;
shapes containing subqueries are re-snapshotted once after each transaction
and diffed against their materialized result. This correctness-first path
preserves nested PostgreSQL query semantics, but does not yet reproduce the
reference service's move-in/move-out tag stream or performance.

## Parity status

| Area | Status |
| --- | --- |
| Single-table snapshot and live log | Implemented |
| Existing Electric v1 client framing | JSON long-poll and SSE integration gate passes; unchanged-client differential gate pending |
| Snapshot/WAL handoff | Repeatable-read snapshot plus bounded WAL replay |
| Shape filtering and selected/queryable columns | Implemented through PostgreSQL |
| Electric v1 disk-format codecs | Snapshot/log/chunk/key codecs and ETF reader |
| Durable runtime and restart recovery | Not wired into the runtime yet |
| Shape-log compaction | Not implemented |
| SSE live mode | Real-service framing gate passes; full reference timing/error oracle pending |
| Subqueries and dependency graphs | Result reconciliation implemented; indexed routing, tags, and exact control stream pending |
| Subset order/limit/offset plans | Implemented with repeatable-read metadata; differential validation pending |
| Dynamic publication membership / low-privilege mode | Not implemented |
| TRUNCATE invalidation | Implemented as handle invalidation/refetch |
| Schema-change invalidation | Not implemented |
| Multi-node read-only replicas and clustering | Not implemented |
| Admission control, OpenTelemetry, Sentry, StatsD | Not implemented |
| On-disk cache compatibility with Elixir | Codec foundation implemented; runtime gate remains |
| Embedded Elixir APIs (`api/1`, plug options) | Not applicable in Go |

## Architecture

- `cmd/electric-sync`: lifecycle, signals, and HTTP startup
- `internal/config`: environment compatibility and validation
- `internal/postgres`: table inspection, safe identifier quoting, snapshots,
  and post-commit shape membership lookups
- `internal/replication`: PostgreSQL wire/pgoutput decoder, WAL receiver,
  transaction buffering, and standby status updates
- `internal/shape`: handles, offsets, snapshot/WAL handoff, materialized rows,
  and bounded in-memory logs
- `internal/httpapi`: Electric v1 HTTP contract, caching headers, and long polls
- `internal/storage/electricv1`: byte-compatible Electric v1 cache codecs

## Recommended next migration steps

1. Extend the executable PostgreSQL gate into a differential suite against the pinned reference.
2. Wire Electric v1 disk codecs and ShapeDb into runtime restart recovery.
3. Replace full subquery result reconciliation with the indexed predicate evaluator.
4. Port move-in/move-out tags and schema reconciliation.
5. Complete clustering, admission control, and observability parity.
