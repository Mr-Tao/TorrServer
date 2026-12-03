package utils

import (
	"os"
	"runtime"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"
)

func FreeOSMem() {
	debug.FreeOSMemory()
}

func FreeOSMemGC() {
	runtime.GC()
	debug.FreeOSMemory()
}

const gcInterval = 4 * time.Second

var (
	gcMu              sync.Mutex
	lastGC            time.Time
	gcTelemetry       freeMemCounters
	evictionGCEnabled = os.Getenv("TS_EVICTION_GC") != "0"
)

// FreeOSMemGCThrottled asynchronously runs at most one
// GC and scavenge operation per gcInterval.
func FreeOSMemGCThrottled() {
	gcTelemetry.requests.Add(1)
	freeOSMemGCThrottled()
}

// FreeOSMemAfterEviction requests the existing throttled GC only when
// the eviction policy is enabled. Other explicit GC sites are unaffected.
func FreeOSMemAfterEviction() {
	requestEvictionGC(evictionGCEnabled, &gcTelemetry, freeOSMemGCThrottled)
}

func requestEvictionGC(enabled bool, counters *freeMemCounters, schedule func()) {
	counters.requests.Add(1)
	if !enabled {
		counters.skippedDisabled.Add(1)
		return
	}
	schedule()
}

func freeOSMemGCThrottled() {
	if !gcMu.TryLock() {
		gcTelemetry.skippedBusy.Add(1)
		return
	}

	if time.Since(lastGC) < gcInterval {
		gcTelemetry.skippedInterval.Add(1)
		gcMu.Unlock()
		return
	}

	gcTelemetry.scheduled.Add(1)
	go func() {
		defer gcMu.Unlock()
		lastGC = time.Now()
		gcTelemetry.started.Add(1)
		FreeOSMem()
		gcTelemetry.elapsedNs.Add(uint64(time.Since(lastGC)))
		gcTelemetry.completed.Add(1)
	}()
}

// Cumulative process-wide counters for the throttled eviction-triggered
// FreeOSMemory path. Other forced GC calls are visible in runtime/metrics.
type freeMemCounters struct {
	requests, skippedBusy, skippedInterval, skippedDisabled atomic.Uint64
	scheduled, started, completed, elapsedNs                atomic.Uint64
}

// FreeMemStats is a non-destructive snapshot. Individual counters are
// atomic; a snapshot taken during a worker transition may differ by one.
type FreeMemStats struct {
	Requests, SkippedBusy, SkippedInterval, SkippedDisabled uint64
	Scheduled, Started, Completed, ElapsedNs               uint64
}

func (c *freeMemCounters) snapshot() FreeMemStats {
	return FreeMemStats{
		Requests:        c.requests.Load(),
		SkippedBusy:     c.skippedBusy.Load(),
		SkippedInterval: c.skippedInterval.Load(),
		SkippedDisabled: c.skippedDisabled.Load(),
		Scheduled:       c.scheduled.Load(),
		Started:         c.started.Load(),
		Completed:       c.completed.Load(),
		ElapsedNs:       c.elapsedNs.Load(),
	}
}

func FreeOSMemGCStats() FreeMemStats {
	return gcTelemetry.snapshot()
}
