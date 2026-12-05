package torrstor

import (
	"fmt"
	"math"
	"strconv"
	"strings"

	"server/log"
)

// Accept explicit integer MiB only, or an empty value/0 for disabled.
// Invalid configuration is logged and disables observation; no policy changes.
func parseSharedCacheBudget(raw string) (int64, error) {
	if raw == "" || raw == "0" {
		return 0, nil
	}
	number, ok := strings.CutSuffix(raw, "MiB")
	if !ok || number == "" || strings.Trim(number, "0123456789") != "" {
		return 0, fmt.Errorf("TS_SHARED_CACHE_BUDGET=%q: expected positive integer MiB (e.g. 72MiB) or 0", raw)
	}
	n, err := strconv.ParseInt(number, 10, 64)
	if err != nil || n <= 0 || n > math.MaxInt64/(1<<20) {
		return 0, fmt.Errorf("TS_SHARED_CACHE_BUDGET=%q: out of range", raw)
	}
	return n << 20, nil
}

type cacheReaderActivity struct {
	registered, participating, inFlight int
	complete bool
}

// This can run from a storage-close callback under an engine lock.
// A reader may hold its mutex while waiting for that engine. Never wait
// for reader or registry locks in diagnostic code.
func (c *Cache) readerActivity() cacheReaderActivity {
	if !c.muReaders.TryRLock() {
		return cacheReaderActivity{}
	}
	readers := make([]*Reader, 0, len(c.readers))
	for r := range c.readers {
		readers = append(readers, r)
	}
	c.muReaders.RUnlock()
	out := cacheReaderActivity{registered: len(readers), complete: true}
	for _, r := range readers {
		if !r.mu.TryLock() {
			out.complete = false
			continue
		}
		st := r.stateSnapshotLocked()
		r.mu.Unlock()
		if readerParticipates(st) {
			out.participating++
		}
		out.inFlight += st.inFlight
	}
	return out
}

func (s *Storage) logSharedBudget(sample int64, st segmentPoolStats, owners map[*Cache]int64) {
	// Include zero-byte registered caches as well as closing, unregistered
	// owners. Registry and reader activity are advisory snapshots taken
	// after releasing the allocator lock, not eviction authorization.
	var registered map[*Cache]bool
	if s.fairObserve {
		registered = make(map[*Cache]bool)
	}
	registryComplete := s.mu.TryLock()
	if registryComplete {
		for _, c := range s.caches {
			if registered != nil {
				registered[c] = true
			}
			if _, ok := owners[c]; !ok {
				owners[c] = 0
			}
		}
		s.mu.Unlock()
	}

	var attributed int64
	for c, n := range owners {
		attributed += n
		a := c.readerActivity()
		log.TLogln(fmt.Sprintf("[RAM cache] storage=%p sample_ns=%d cache=%p hash=%s active_bytes=%d readers=%d participating_readers=%d in_flight=%d activity_complete=%v closed=%v",
			s, sample, c, c.hash.HexString(), n, a.registered, a.participating, a.inFlight, a.complete, c.isClosed.Load()))
	}
	log.TLogln(fmt.Sprintf("[BUDGET storage] storage=%p sample_ns=%d mode=%s budget_bytes=%d active_bytes=%d free_bytes=%d retained_bytes=%d over_budget_bytes=%d active_over_budget_bytes=%d peak_over_budget_bytes=%d attributed_bytes=%d unattributed_bytes=%d cache_snapshots=%d registry_complete=%v",
		s, sample, s.budgetMode(), st.budgetBytes, st.activeBytes, st.freeBytes, st.retainedBytes, st.overBudgetBytes, st.activeOverBudgetBytes, st.peakOverBudgetBytes, attributed, st.activeBytes-attributed, len(owners), registryComplete))
	if s.coordinator != nil {
		s.coordinator.logStats()
	}
	if s.fairObserve {
		s.logFairAllocation(sample, st, owners, registered, registryComplete)
	}
}
