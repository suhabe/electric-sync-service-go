# Upstream compatibility oracle

The compatibility target is the `packages/sync-service` tree from
`electric-sql/electric` at:

- commit: `d9d2666f21129719efc4c2ceb8f6d1f3c957a6cf`
- commit date: `2026-08-27T12:58:28+02:00`
- subject: `fix(client): handle stream start rejection in subscribe (#4738)`
- source: <https://github.com/electric-sql/electric/tree/d9d2666f21129719efc4c2ceb8f6d1f3c957a6cf/packages/sync-service>

All compatibility fixtures and expected HTTP behavior must identify this SHA.
Changing the oracle requires a new differential run and review of every open
gate in `COMPATIBILITY.md`.

## Observable contract inventory

1. Shape HTTP API: methods, authentication, validation, errors, headers,
   caching, offsets, handles, JSON, long-polling, SSE, and subset snapshots.
2. PostgreSQL integration: configuration, publications, slots, pgoutput,
   type text encodings, partitions, replica identity, reconnect, and schema
   reconciliation.
3. Shape semantics: expressions, casts, selected/queryable columns, DNF plans,
   subqueries, dependency layers, tags, move-in/out, subsets, and log modes.
4. Persistence: PureFileStorage v1, ETF metadata, snapshot/log/chunk/key/action
   files, compaction, ShapeDb v4, torn writes, and restart boundaries.
5. Operations: environment variables, entrypoint, health, graceful shutdown,
   admission control, clustering/read-only instances, metrics, traces, and
   logging.
