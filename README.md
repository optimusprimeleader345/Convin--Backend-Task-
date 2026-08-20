# webhook-ingest

A Go service that receives call-completion webhooks from a telephony provider,
stores them, and maintains per-account call statistics.

This started as a take-home debugging exercise: the service had four defects
(duplicate records, drifting stats, recordings never marked processed, and
in-flight work lost on deploy) that a green test suite didn't catch. Those
are fixed here. See [`SOLUTION.md`](./SOLUTION.md) for what was broken, why,
and the reasoning behind the deduplication strategy.

## Running it

\`\`\`bash
docker compose up -d --build   # Postgres, Redis, and the service
curl localhost:8080/healthz    # -> ok
go test ./...                  # the test suite
go test -race ./...            # same, with the race detector
\`\`\`

`make reset` (or `docker compose down -v && docker compose up -d --build` on
Windows, where `make` isn't available by default) tears everything down, wipes
the volumes, and starts fresh. Do this after pulling changes that add a new
migration.

**Already running Postgres or Redis locally?** The published host ports are
overridable — copy `.env.example` to `.env` and change `APP_PORT`,
`POSTGRES_PORT`, `REDIS_PORT`, then point `DATABASE_URL` and `REDIS_ADDR` at
your chosen ports so `go test ./...` finds them. If port 5432 is already in
use by another Postgres install (native or otherwise), this is the fix —
`netstat -ano | findstr :5432` (Windows) or `lsof -i :5432` (macOS/Linux)
will show what's holding it.

Tests run against the Postgres and Redis started by Compose, so bring the
stack up first. They clean up after themselves and are safe to run
repeatedly.

Migrations are plain SQL in `migrations/`, applied by Postgres on first start
of an empty volume. Add new ones as `003_*.sql` and run `make reset` (or the
Windows equivalent above) to apply them.

## Idempotency

The provider delivers **at least once**: it retries any non-2xx response, and
occasionally redelivers an event even after a 200. `event_id` is stable
across redeliveries.

Ingestion is made idempotent with a `UNIQUE` constraint on `events.event_id`
plus a single atomic `INSERT ... ON CONFLICT (event_id) DO NOTHING` — see
`internal/store/store.go`'s `InsertEventIfNew` and `SOLUTION.md` for the
reasoning behind this over a Redis-based approach.

## The API

**`POST /webhooks/calls`**

\`\`\`json
{
  "event_id":      "evt_01H8XK2M9P",
  "call_id":       "call_9f2ab31c",
  "account_id":    "acc_123",
  "status":        "completed",
  "duration_sec":  143,
  "recording_url": "https://recordings.example.com/9f2ab31c.wav",
  "occurred_at":   "2026-08-13T09:12:00Z"
}
\`\`\`

`status` is one of `completed`, `failed`, `no_answer`. Redelivering the same
`event_id` is safe and does not double-count.

**`GET /accounts/{account_id}/stats`** — returns the in-memory aggregate. The
durable copy of the same numbers lives in the `account_stats` table.

**`GET /healthz`**

## Layout

\`\`\`
cmd/server/           entrypoint and wiring
internal/config/      environment configuration
internal/store/       Postgres repository (event dedup, calls, account stats)
internal/stats/       in-memory per-account totals
internal/ingest/      webhook ingestion and background recording processing
internal/httpapi/     routes and handlers
internal/redisclient/ Redis connection
internal/testutil/    shared test setup
migrations/           schema
\`\`\`

## Notes on the fixes

- **Dedup race**: the previous check-then-insert (`EventExists` then
  `InsertEvent`) allowed concurrent redeliveries of the same event to both
  pass the check before either inserted. Replaced with one atomic
  `INSERT ... ON CONFLICT DO NOTHING`, backed by a `UNIQUE` constraint.
- **Stats cache race**: `stats.Cache.Record` mutated its map without holding
  the mutex `Get` used for reads. Fixed by locking in `Record` too.
- **Silently failed recording updates**: the background goroutine that marks
  a recording processed used the *request's* context, which is canceled as
  soon as the HTTP handler returns. It now uses its own timeout-bounded
  context, and logs failures instead of discarding them.
- **Work lost on deploy**: that goroutine was untracked, so graceful shutdown
  (which only waits on active HTTP handlers) could exit while it was still
  running. It's now tracked with a `sync.WaitGroup`, and `main.go` waits on
  it during shutdown.

Full reasoning and trade-offs are in [`SOLUTION.md`](./SOLUTION.md).