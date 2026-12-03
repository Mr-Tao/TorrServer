package utils

import (
	"os"
	"testing"
	"time"
)

func TestFreeMemCountersSnapshot(t *testing.T) {
	var c freeMemCounters
	c.requests.Add(3)
	c.skippedBusy.Add(1)
	c.skippedInterval.Add(1)
	c.scheduled.Add(1)
	c.started.Add(1)
	c.completed.Add(1)
	c.elapsedNs.Add(uint64(5 * time.Millisecond))
	want := FreeMemStats{Requests: 3, SkippedBusy: 1, SkippedInterval: 1, Scheduled: 1, Started: 1, Completed: 1, ElapsedNs: 5000000}
	if got := c.snapshot(); got != want {
		t.Fatalf("snapshot = %+v, want %+v", got, want)
	}
	if got := c.snapshot(); got != want {
		t.Fatalf("snapshot reset counters: %+v", got)
	}
}

func TestEvictionGCPolicy(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		var counters freeMemCounters
		calls := 0
		for i := 0; i < 10; i++ {
			requestEvictionGC(enabled, &counters, func() {
				calls++
				counters.scheduled.Add(1)
			})
		}
		want := FreeMemStats{Requests: 10, SkippedDisabled: 10}
		wantCalls := 0
		if enabled {
			want.SkippedDisabled = 0
			want.Scheduled = 10
			wantCalls = 10
		}
		if got := counters.snapshot(); got != want || calls != wantCalls {
			t.Fatalf("enabled=%t: stats=%+v calls=%d, want %+v calls=%d",
				enabled, got, calls, want, wantCalls)
		}
	}
}

// Run this in a fresh test process with TS_EVICTION_GC=0 to verify the
// actual exported entry point, without running a forced GC worker.
func TestEvictionGCDisabledEntryPoint(t *testing.T) {
	if os.Getenv("TS_EVICTION_GC") != "0" {
		t.Skip("requires TS_EVICTION_GC=0 at process startup")
	}
	before := FreeOSMemGCStats()
	for i := 0; i < 5; i++ {
		FreeOSMemAfterEviction()
	}
	want := before
	want.Requests += 5
	want.SkippedDisabled += 5
	if got := FreeOSMemGCStats(); got != want {
		t.Fatalf("disabled entry point: got %+v, want %+v", got, want)
	}
}
