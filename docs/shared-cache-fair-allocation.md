# Shared cache fair allocation (shadow experiment)

Enable alongside the existing budget and statistics:

    export TS_SHARED_CACHE_BUDGET=72MiB
    export TS_SHARED_CACHE_MODE=enforce-idle
    export TS_BLOCK_POOL=1
    export TS_STATS=1
    export TS_SHARED_CACHE_FAIR_OBSERVE=1

No target is applied to eviction, request scheduling, readahead or the API.
The existing idle coordinator remains unchanged. The new flag is independent
of its mode; it is disabled by default.

The planning budget is the shared budget minus the entire configured pool
reserve (8 MiB when enabled) and RAM owned by fixed caches or unattributed
owners. Previously active caches with no readers and a completed close
past the idle grace are assigned zero in the *plan*. Never-used, parked,
closing, unregistered, disk and unpatched caches are fixed. Active demand
uses the current nominal cache capacity (including auto-cache adjustments)
as a ceiling, not a measured consumption rate. The nominal value is
published atomically for diagnostics alongside the legacy capacity writes.
The planner does not change legacy capacity synchronization.

The minimum working-set estimate is the union of whole pieces touching
the current positions and known in-flight ranges of participating readers.
It is an upper estimate of these selected pieces (a short last piece is
rounded up); it is not a bound on all memory required for smooth playback.
Unknown ranges, busy snapshot locks or incomplete registry snapshots
invalidate the plan. Floors above nominal ceilings or an insufficient
remaining budget are infeasible, never silently shrunk.

Max-min fairness equalizes absolute byte targets subject to floors and
ceilings, and redistributes unused capacity. With 72 MiB total, an 8 MiB
pool reserve, no fixed memory and two 64 MiB demands with small floors,
the targets are 32 MiB each. With one demand the target is 64 MiB.
A floor of 40 MiB for one gives targets 40/24 MiB. No bitrate inference
or per-reader weighting is attempted.

Join FAIR cache/storage records with RAM/BUDGET records using storage
and sample_ns. Ownership is a coherent allocator snapshot; activity and
nominal values are sampled later and are advisory. A target of -1 means
no proposal (fixed cache or invalid plan); zero is a proposed idle
target only. If feasible=false, ignore aggregate target_bytes as well.
Observe-only computation is not authorization to evict, and cannot
establish a hard memory cap. Before enforcement, unify target use in
protected windows, request priorities, readahead, local eviction and
preload (apihelper.go, preload.go, torrent.go), and verify engine behavior.

Use two simultaneously playing distinct torrents, stop one, then resume
it. Compare target/floor/active bytes, pool and fixed overhead, invalid
samples, and playback behavior. This experiment intentionally does not
solve active-cache overcommit.
