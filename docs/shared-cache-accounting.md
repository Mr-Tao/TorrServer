# Shared RAM accounting — observation only

This stage does not enforce a shared capacity or change the reader window,
per-torrent capacity, eviction selection, pool reserve or GC policy.

Each Storage (normally one per BTServer) owns a ledger of RAM payload
blocks, even with TS_BLOCK_POOL=0. The allocator's existing mutex protects
the free list and the ownership counters. Allocation and zeroing are done
outside that mutex. No allocator operation acquires cache/engine locks.

* active_bytes: capacity of checked-out RAM blocks, including blocks being
  installed/released by a piece, across all caches of this Storage.
* free_bytes: full-size blocks retained in the pool.
* retained_bytes: active + free; the quantity to budget in the next stage.
* peak_bytes: high water mark of retained_bytes since Storage creation.
* allocated_bytes and dropped_bytes: cumulative capacity obtained from
  make and relinquished by this allocator (not actual OS allocation/free).
* reference_capacity_bytes: configured Storage capacity, **not an enforced
  shared limit**. Existing per-torrent limits still apply.

The gauges and counters are read in one locked snapshot:
retained_bytes = allocated_bytes - dropped_bytes = active_bytes + free_bytes.
Partial writes/retransmissions don't change block ownership; short tails
are counted by their slice capacity and never pooled. Reuse transfers
ownership from free to active without increasing retained_bytes.

Cache.Close explicitly releases RAM pieces after detaching the immutable
piece map, without holding muPieces while taking piece locks. A WriteAt
on an already closed cache returns io.ErrClosedPipe (checked under the
piece lock). Late returns from closing caches cannot refill the pool.
Last cache removal still trims free blocks.

With TS_STATS=1, [RAM storage] and [POOL storage] are emitted from cache
reporters, throttled per Storage (~2 s, plus a final snapshot on cache
close). A snapshot may include in-flight allocator operations and blocks
in a closing cache; it does not depend on registry membership. The storage
pointer distinguishes independent instances. CSTAT remains unchanged.

This is owned payload capacity, not Go heap usage or RSS. It excludes
allocator rounding, metadata, network buffers, C allocations and memory
awaiting GC. No admission control or cross-torrent eviction is added.
