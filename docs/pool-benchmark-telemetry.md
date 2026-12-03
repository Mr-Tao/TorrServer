# Pool benchmark telemetry

Enable TS_STATS=1 for both runs. Keep TS_PATCH, TS_SHA1_OPENSSL,
GOMEMLIMIT, cache capacity, transport settings, player and request pattern
constant. Change only TS_BLOCK_POOL (0 versus 1).

- CSTAT: existing cache maintenance counters, unchanged semantics except the
  misleading zero GC fields were removed. The maintenance counters are still
  process-wide and reset by cache loggers; use one torrent for comparison.
- POOL storage: cumulative hits/misses; free is a point-in-time byte gauge.
- GC process cumulative: requests to the throttled FreeOSMemory path, rejected
  calls (busy/interval), scheduled/started/completed workers, cumulative elapsed
  nanoseconds of completed workers. This is wall time, not CPU time. Other
  explicit GC sites are not included.
- RUNTIME process cumulative: automatic and forced GC cycles, heap allocation
  bytes and objects, GC and scavenger CPU seconds (runtime estimates).
  live_bytes, heap_objects_bytes, heap_released_bytes and total_bytes are gauges,
  not cumulative counters or OS RSS. live_bytes is as of the most recent GC.
  The reporter runs once per process, including idle periods, every ~2 seconds.

For a 60-second comparison use differences between timestamped cumulative
snapshots closest to both endpoints. Report actual elapsed time and normalize
against delivered/downloaded bytes if available. Measure RSS and swap externally.
Close the cache UI to avoid its 100 ms HTTP polling during profiling.
The default GC policy retains the four-second throttle and eviction trigger.

## Eviction GC policy experiment

TS_EVICTION_GC=0 disables the throttled FreeOSMemory request made after
successful eviction in Cache.cleanPieces. Unset or 1 retains the prior
behavior. Automatic runtime GC, other explicit GC calls and Cache.Close
remain unchanged. The setting is read once at process startup.

The GC process line includes skipped_disabled. In a steady-state disabled
run, requests and skipped_disabled should increase equally, with no new
workers from that path. Runtime forced_gc may still increase for other
reasons, particularly at torrent close.

| Variant | TS_BLOCK_POOL | TS_EVICTION_GC |
| --- | --- | --- |
| A | 0 | 1 |
| B | 1 | 1 |
| C | 0 | 0 |
| D | 1 | 0 |

Use the same binary and restart between variants. First compare B and D,
then A and C if memory headroom permits. Keep GOGC, GOMEMLIMIT,
TS_PREFER_PLAIN, transport settings, cache capacity and playback pattern
unchanged. Capture CPU profiles and RSS/VmSwap from /proc/PID/status;
compare equal-length steady-state windows and repeat in reverse order.
Stop a run if memory pressure or playback stalls become unacceptable.
Disabling eviction GC is experimental, not a change to the default.
