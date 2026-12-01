package utils

import (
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
