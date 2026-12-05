# Shared RAM budget — observe only

Set TS_SHARED_CACHE_BUDGET=72MiB and TS_STATS=1. Unset or 0 disables
budget reporting. Only positive integer MiB is accepted; invalid values
are logged and observation is disabled. The setting is immutable for a
Storage. It is not a cache capacity setting and does not change allocation,
eviction, readahead, GC, pool reserve or request admission.

The global limit is compared with retained_bytes = active_bytes + free_bytes.
over_budget_bytes is max(0, retained - budget); active_over_budget_bytes
excludes free blocks, showing how much trimming the pool alone cannot solve.
peak_over_budget_bytes is based on the ownership high water mark, including
transient allocation peaks between log samples. All are byte counts.

Each allocator get/put attributes checked-out blocks to a Cache instance
under the same mutex as global ownership, including closing caches no
longer in the registry. Zero owners are removed; pool blocks are unowned.
The ownership snapshot is coherent with the global counters. Registered
zero-byte caches are included for diagnostics. Pointer plus hash distinguishes
replacement instances. unattributed_bytes should be zero in production.

[RAM cache] reader counts are advisory: participating follows the existing
readerParticipates predicate (in-flight operations remain protected even
after reader Close). in_flight counts operations, not readers. Registry,
closed and reader snapshots are taken after releasing the allocator lock;
they are not permission to evict, nor synchronized with ownership.
Reader and registry locks are tried, never waited on: activity_complete=false
means reader counts may be partial, registry_complete=false means zero-byte
registered caches may be omitted. Ownership remains coherent regardless.
The sample_ns field groups corresponding budget and per-cache lines.
The allocator never takes cache/reader locks. Disk payload is not counted.

To test on a memory-constrained NAS, keep the 64 MiB per-torrent limit and
existing GC parameters. Test one stream, then a short overlap with a second
torrent (prefer the previous cache in its 30 s idle timeout). Observe global
and per-cache byte counts and /proc memory. Abort the overlap on sustained
low available memory, swap activity or stalls. This stage does not constrain
memory and two torrents can still exceed the budget substantially.

## Experimental enforce-idle mode

TS_SHARED_CACHE_MODE=enforce-idle (with a positive shared budget) starts
one asynchronous worker per Storage. Unset/observe preserves observation
only. A bounded nonblocking wake signal is emitted after allocator lock
release on over-budget checkout or return with free blocks. A completed final reader close also wakes
the worker. The worker retries at 100 ms intervals for at most six rounds
per wake, with at most sixteen 2 MiB passes per round. It does not wait in
allocation and is not a hard cap. No active-reader eviction or capacity
redistribution is implemented.

Only a RAM cache that previously had a registered reader and has completed
all reader closes, with no registered reader (including parked readers)
for at least 500 ms, is eligible. Eligibility is checked under the existing
eviction barrier and maintenance lock on each batch, not from log snapshots.
New caches are never treated as idle solely because they have zero readers.
The segment invalidation path is shared with local cleanup; engine busy
segments are skipped. Reclaimed bytes are counted in the actual storage
callback under the piece lock, not via a before/after size difference.
No direct payload release or forced GC is added.

When active payload fits, trim just the excess free blocks. Otherwise
evict a bounded idle batch, then trim excess free blocks (allow concurrent
reuse). The 2 MiB batch can reclaim slightly more than immediate need.
The reserve is still bounded by the original pool limit. The worker never
holds the allocator lock while calling the engine. Storage.Close signals
stop but deliberately does not join under a possible engine lock.

[BUDGET enforce cumulative] reports wakes, passes, no-progress passes,
failures, idle-evicted and explicitly trimmed bytes. The counters are
independently sampled. Peak overage remains historical, not reset when
budget is met. Test the same old-reader-close/new-torrent overlap with
TS_SHARED_CACHE_BUDGET=72MiB and GOMEMLIMIT=150MiB. Compare peak,
GC CPU/cycles, pool allocations, and playback; an asynchronous overshoot
is expected, and all-active pressure can remain unresolved.
