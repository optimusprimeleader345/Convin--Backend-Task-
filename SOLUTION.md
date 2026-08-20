# Solution

## What was broken, and why

**Duplicate call records / drifting stats.** `Ingest` deduplicated with a
`SELECT` (`EventExists`) followed by a separate `INSERT`. That's a
check-then-act race: two concurrent deliveries of the same `event_id` (the
provider redelivers even after a 200) could both observe "not found" before
either had inserted, so both proceeded to insert an event row, upsert the
call, and increment `account_stats`. The `events` table only had a plain
index on `event_id`, not a `UNIQUE` constraint, so nothing at the DB layer
stopped the duplicate row either.

Independently, `stats.Cache.Record` mutated its map without holding
`c.mu` at all (`Get` took a read lock; `Record` took none). Any two
concurrent calls to `Record` race on the map, which can silently lose
increments or panic under `go test -race` / real load — a second,
separate contributor to stat drift even when every `event_id` is unique.

**Recordings never marked processed, silently.** `processRecording` ran in
a goroutine using the *inbound HTTP request's* `context.Context`. That
context is canceled as soon as the handler returns — which happens right
after the goroutine is launched — so the later `MarkRecordingProcessed`
call almost always failed with a canceled-context error. That error was
then discarded (`// TODO: handle`), which is why nothing showed up in the
logs.

**In-flight work disappearing on deploy.** The recording goroutine was
fire-and-forget: nothing tracked it, and `main.go`'s shutdown only called
`srv.Shutdown`, which waits for active HTTP handlers, not detached
goroutines. On SIGTERM the process could exit while recording jobs were
mid-flight, silently dropping them — exactly the deploy symptom in the
report.

## Why this deduplication strategy

I made `event_id` uniqueness a Postgres `UNIQUE` constraint and replaced
the two-step check-then-insert with one atomic
`INSERT ... ON CONFLICT (event_id) DO NOTHING`, branching on rows-affected
to decide whether to run the downstream effects (call upsert, stats
increment, recording kick-off).

I considered a Redis `SETNX event_id` as the dedup gate instead. It's
appealing for being off the Postgres write path, but it introduces a
window where Redis says "seen" while Postgres never durably got the row
(e.g. a crash between the two calls) — the event is then dropped forever,
which is worse than the bug we're fixing. Tying dedup to the same
transaction as the durable write removes that window entirely: there is
no state where "deduped" and "stored" can disagree. Redis is a good fit
for a *fast rejection* layer in front of this (see below), just not as
the source of truth for correctness.

## At 10,000 webhooks/sec

The atomic `INSERT ... ON CONFLICT` still works correctness-wise, but
every request would round-trip Postgres for dedup, which won't scale
alone. I'd add a Redis `SET event_id NX EX <ttl>` in front as a
probabilistic fast-path: a hit is almost certainly a duplicate and can be
rejected before touching Postgres; a miss still goes through the
Postgres-level constraint as the correctness backstop (so a Redis
eviction or restart can't reintroduce the double-count bug — it can only
cost a redundant DB round-trip). I'd also move `IncrementAccountStats`
off the synchronous request path — batch increments in Redis and flush to
Postgres on a short interval, or push events onto a queue and update
`account_stats` from a consumer — since serializing every single-row
`UPDATE ... SET call_count = call_count + 1` through one row will become
the bottleneck well before 10k/sec.
