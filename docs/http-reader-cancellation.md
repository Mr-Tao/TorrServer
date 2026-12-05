# HTTP reader cancellation

The idle-budget handoff test showed overlapping participating readers after switching players. A stream reader was derived from context.Background(), even though its engine ReadContext already supports cancellation. HTTP ServeContent may be blocked in a read when the remote connection is closed.

The stream now creates its reader from req.Context(). Explicit reader close still cancels the child context; the existing drain/unregister path remains responsible for cleanup. No stream-duration timeout is introduced. Non-HTTP callers retain their existing background context. TS_STATS=1 logs STREAM lifecycle open/close, request error and close duration; the reader pointer correlates open and close within a process. These are handler lifecycle timings, not a direct measurement of socket-close-to-cancellation latency.

Regression coverage: TestHTTPDisconnectCancelsBlockedTorrentRead uses a real loopback HTTP server and a torrent with no available pieces, cancels the client request while ServeContent is blocked, and requires the handler to return and the reader to unregister within three seconds. The existing explicit-close test remains unchanged in intent.

NAS follow-up: repeat the same switch sequence with the 72 MiB enforce-idle budget. Check STREAM lifecycle records, RAM cache reader counts, peak_over_budget_bytes, auto_gc deltas, and /proc RSS. Concurrent active caches can still exceed the idle-only budget.
