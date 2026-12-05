package torrstor

import (
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"server/log"
)

const (
	idleBudgetGrace = 500 * time.Millisecond
	idleBudgetRetry = 100 * time.Millisecond
	idleBudgetPasses = 16
	idleBudgetRounds = 6
)

// Only a previously registered reader's completed close can establish
// idleness. Keep closing readers accounted until engine Close returns.
func (c *Cache) finishReaderClose() {
	c.muReaders.Lock()
	c.closingReaders--
	idle := !c.isClosed.Load() && len(c.readers) == 0 && c.closingReaders == 0
	if idle {
		c.idleSince = time.Now()
	}
	c.muReaders.Unlock()
	if idle && c.storage != nil && c.storage.coordinator != nil {
		c.storage.coordinator.signal()
	}
}

// Caller holds evictionMu exclusively, preventing new registration/IO.
// Unlike diagnostics, eligibility is checked afresh under the barrier.
func (c *Cache) idleEligibleLocked(now time.Time) bool {
	if c.isClosed.Load() || !c.muReaders.TryRLock() {
		return false
	}
	defer c.muReaders.RUnlock()
	return len(c.readers) == 0 && c.closingReaders == 0 &&
		!c.idleSince.IsZero() && now.Sub(c.idleSince) >= idleBudgetGrace
}

func (c *Cache) evictIdleRAM(now time.Time, target int64) (int64, error) {
	if !c.patchEnabled || c.useDisk || c.isClosed.Load() || target <= 0 ||
		!c.muRemove.TryLock() {
		return 0, nil
	}
	defer c.unlockMaintenance()
	if !c.evictionMu.TryLock() {
		return 0, nil
	}
	defer c.evictionMu.Unlock()
	if !c.idleEligibleLocked(now) {
		return 0, nil
	}
	freed, err := c.discardRAMSegments(nil, min(target, ramEvictionBatchBytes))
	c.filled = max(int64(0), c.filled-freed)
	return freed, err
}

type idleBudgetCoordinator struct {
	storage *Storage
	wake chan struct{}
	stopCh chan struct{}
	done chan struct{}
	stopOnce sync.Once
	wakeups, passes, noProgress, failures atomic.Uint64
	evictedBytes, trimmedBytes atomic.Uint64
}

func newIdleBudgetCoordinator(s *Storage) *idleBudgetCoordinator {
	return &idleBudgetCoordinator{
		storage: s,
		wake: make(chan struct{}, 1),
		stopCh: make(chan struct{}),
		done: make(chan struct{}),
	}
}

func (w *idleBudgetCoordinator) signal() {
	select {
	case <-w.stopCh:
		return
	default:
	}
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

func (w *idleBudgetCoordinator) stop() {
	w.stopOnce.Do(func() { close(w.stopCh) })
}

func (w *idleBudgetCoordinator) stopped() bool {
	select {
	case <-w.stopCh:
		return true
	default:
		return false
	}
}

func (s *Storage) budgetMode() string {
	if s.coordinator != nil {
		return "enforce-idle"
	}
	return "observe"
}

func (w *idleBudgetCoordinator) run() {
	defer close(w.done)
	for {
		select {
		case <-w.stopCh:
			return
		case <-w.wake:
		}
		if w.stopped() {
			return
		}
		w.wakeups.Add(1)
		// At most six rounds per wake; retry with a delay when busy,
		// in grace, or out of eligible victims. New allocations can
		// queue a later wake, but cannot create extra workers.
		for round := 0; round < idleBudgetRounds; round++ {
			for pass := 0; pass < idleBudgetPasses; pass++ {
				if w.stopped() {
					return
				}
				if w.storage.pool.snapshot().overBudgetBytes == 0 {
					break
				}
				if !w.reclaimPass(time.Now()) {
					w.noProgress.Add(1)
					break
				}
			}
			if w.storage.pool.snapshot().overBudgetBytes == 0 {
				break
			}
			timer := time.NewTimer(idleBudgetRetry)
			select {
			case <-w.stopCh:
				timer.Stop()
				return
			case <-timer.C:
			}
		}
	}
}

// Reclaim only from idle caches. A pool transfer alone does not lower
// retained bytes; trim after the transfer, allowing concurrent reuse.
// If active bytes fit, trimming free blocks alone suffices.
func (w *idleBudgetCoordinator) reclaimPass(now time.Time) bool {
	p := w.storage.pool
	st, owners := p.snapshotWithOwners()
	if st.overBudgetBytes == 0 {
		return false
	}
	w.passes.Add(1)
	if st.activeOverBudgetBytes == 0 {
		n := p.trimToBudget()
		w.trimmedBytes.Add(uint64(n))
		return n > 0
	}

	type candidate struct {
		cache *Cache
		bytes int64
	}
	list := make([]candidate, 0, len(owners))
	for c, n := range owners {
		if n > 0 && !c.isClosed.Load() {
			list = append(list, candidate{c, n})
		}
	}
	sort.Slice(list, func(i, j int) bool {
		if list[i].bytes != list[j].bytes {
			return list[i].bytes > list[j].bytes
		}
		return list[i].cache.hash.HexString() < list[j].cache.hash.HexString()
	})
	var freed int64
	for _, v := range list {
		if w.stopped() {
			break
		}
		st = p.snapshot()
		if st.activeOverBudgetBytes == 0 {
			break
		}
		// Reclaim a full bounded batch when active data is over budget,
		// retaining any spare blocks that fit for the next download.
		n, err := v.cache.evictIdleRAM(now, ramEvictionBatchBytes)
		freed += n
		if err != nil {
			w.failures.Add(1)
			log.TLogln("Shared idle RAM eviction:", err)
		}
		if n > 0 {
			break // release the reader barrier between batches
		}
	}
	w.evictedBytes.Add(uint64(freed))
	trimmed := p.trimToBudget()
	w.trimmedBytes.Add(uint64(trimmed))
	return freed > 0 || trimmed > 0
}

func (w *idleBudgetCoordinator) logStats() {
	log.TLogln(fmt.Sprintf("[BUDGET enforce cumulative] storage=%p wakeups=%d passes=%d no_progress=%d failures=%d idle_evicted_bytes=%d trimmed_bytes=%d",
		w.storage, w.wakeups.Load(), w.passes.Load(), w.noProgress.Load(), w.failures.Load(),
		w.evictedBytes.Load(), w.trimmedBytes.Load()))
}
