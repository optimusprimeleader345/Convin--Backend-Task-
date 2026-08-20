# Solution

## What was broken

**Duplicate events / wrong stats.**
The code checked "does this event already exist?" and then inserted it —
as two separate steps. If the same event arrived twice at almost the same
time (which happens, since the provider retries), both requests could
check first and both see "no, it doesn't exist yet." So both would insert
it. That's how duplicates got in. The `events` table also had no unique
constraint on `event_id`, so nothing stopped this from happening even at
the database level.

There was a second, separate bug causing bad stats too. The in-memory
stats cache had a `Get` function that used a lock, but the `Record`
function — the one that actually writes new numbers — had no lock at all.
So two requests writing to the same account's stats at the same time could
step on each other and lose an update. This happens even without any
duplicate events involved.

**Recordings never marked as processed.**
When a recording came in, the code started a background job to mark it
processed later. But that job was using the context from the HTTP
request. In Go, that context dies the second the request finishes — which
is basically right after the background job starts. So the job would try
to update the database with an already-dead context, fail, and the error
just got thrown away without being logged. That's why nothing showed up
in the logs.

**Work disappearing during deploys.**
That same background job wasn't tracked anywhere. When the app shuts down
for a deploy, it only waits for HTTP requests to finish — it has no idea
these background jobs exist. So if a job was still running when the
deploy happened, it just got killed mid-way and the work was lost.

## Why I fixed dedup this way

I added a unique constraint on `event_id` in the database, and changed the
insert to use `INSERT ... ON CONFLICT DO NOTHING`. This does the "check if
it exists" and "insert it" as one single step instead of two, so there's
no gap where two requests can both think they're first.

I also thought about using Redis instead — mark an event as "seen" in
Redis before saving it. But that has a problem: if the app crashes right
after marking it seen in Redis but before actually saving it to the
database, that event is gone for good. Redis thinks it's handled, but it
never actually got stored. That's worse than the original bug. Doing the
check and the save together, in the same database step, means that can't
happen.

## What I'd change for 10,000 requests/sec

At that scale, hitting the database on every single request just to check
for duplicates would become a bottleneck. I'd put Redis in front as a fast
first check — if Redis says "already seen," reject it right away without
touching the database. If Redis says "new," it still goes through the
same database check as a backup, so even if Redis loses data, we never
get a wrong answer, just some extra work.

I'd also stop updating the stats table on every single webhook. Right now
every request does its own database update to bump the call count by one,
which gets slow fast under heavy load on the same account. I'd batch these
updates instead — count them up somewhere fast like Redis and save them to
the database every few seconds, rather than one at a time.