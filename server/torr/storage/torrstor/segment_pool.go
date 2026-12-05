package torrstor

import (
	"sync"
	"sync/atomic"
)

// Keep a bounded reserve of full-size RAM segments per Storage, separate
// from the existing per-cache capacity. A zero limit disables reuse but
// retains accounting. Short tail segments are never pooled.
const segmentPoolMaxBlocks = 32 // 8 MiB at 256 KiB per segment

// segmentPool is the ownership ledger for RAM payload blocks, even when
// reuse is disabled. The same lock protects free-list transitions and
// accounting, so a snapshot never counts a block in both states.
// It never acquires cache or piece locks.
type segmentPool struct {
	mu     sync.Mutex
	free   [][]byte
	limit  int // immutable
	hits   uint64
	misses uint64

	activeBytes    int64
	peakBytes      int64
	allocatedBytes uint64
	droppedBytes   uint64
	budgetBytes    int64 // immutable; zero disables observation
	owners         map[*Cache]int64 // positive checked-out capacity; guarded by mu
	onPressure     func() // immutable; nonblocking signal only, called outside mu
}

func (p *segmentPool) get(length int64) []byte {
	return p.getFor(nil, length)
}

func (p *segmentPool) getFor(owner *Cache, length int64) []byte {
	if p == nil {
		return make([]byte, int(length))
	}

	if p.limit > 0 && length == memSegmentSize {
		p.mu.Lock()
		n := len(p.free)
		if n != 0 {
			seg := p.free[n-1]
			p.free[n-1] = nil
			p.free = p.free[:n-1]
			p.hits++
			p.addOwnerLocked(owner, int64(cap(seg)))
			pressure := p.pressureLocked()
			p.mu.Unlock()
			if pressure {
				p.onPressure()
			}

			// Preserve zero-initialization semantics for responsive
			// readers, including unwritten bytes within the segment.
			clear(seg)
			return seg
		}
		p.misses++
		p.mu.Unlock()
	}

	// Do not hold the shared lock while allocating/zeroing a new block.
	seg := make([]byte, int(length))
	p.mu.Lock()
	n := int64(cap(seg))
	p.addOwnerLocked(owner, n)
	p.allocatedBytes += uint64(n)
	p.peakBytes = max(p.peakBytes, p.activeBytes+int64(len(p.free))*memSegmentSize)
	pressure := p.pressureLocked()
	p.mu.Unlock()
	if pressure {
		p.onPressure()
	}
	return seg
}

// The caller must exclusively own a block obtained from get and
// relinquish all access after put. Closing caches never refill the pool.
func (p *segmentPool) put(seg []byte, closing *atomic.Bool) {
	p.putFor(nil, seg, closing)
}

func (p *segmentPool) putFor(owner *Cache, seg []byte, closing *atomic.Bool) {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer func() {
		// A later return can make an otherwise unreclaimable overage
		// pool-only, even after the worker exhausted its retries.
		pressure := len(p.free) != 0 && p.pressureLocked()
		p.mu.Unlock()
		if pressure {
			p.onPressure()
		}
	}()

	n := int64(cap(seg))
	p.addOwnerLocked(owner, -n)
	if int64(len(seg)) == memSegmentSize && n == memSegmentSize &&
		(closing == nil || !closing.Load()) && len(p.free) < p.limit {
		p.free = append(p.free, seg)
		return
	}
	p.droppedBytes += uint64(n)
}

// Ownership transitions and the global total use the same lock.
func (p *segmentPool) addOwnerLocked(owner *Cache, delta int64) {
	p.activeBytes += delta
	if owner == nil {
		return
	}
	if p.owners == nil {
		p.owners = make(map[*Cache]int64)
	}
	n := p.owners[owner] + delta
	if n == 0 {
		delete(p.owners, owner)
	} else {
		p.owners[owner] = n
	}
}

func (p *segmentPool) pressureLocked() bool {
	return p.onPressure != nil && p.budgetBytes > 0 &&
		p.activeBytes+int64(len(p.free))*memSegmentSize > p.budgetBytes
}

// Drop only free blocks needed to meet the budget. Recheck under the
// allocator lock so concurrent reuse cannot lead to over-trimming.
func (p *segmentPool) trimToBudget() int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	var dropped int64
	for p.budgetBytes > 0 && len(p.free) > 0 &&
		p.activeBytes+int64(len(p.free))*memSegmentSize > p.budgetBytes {
		i := len(p.free)-1
		p.free[i] = nil
		p.free = p.free[:i]
		dropped += memSegmentSize
	}
	p.droppedBytes += uint64(dropped)
	return dropped
}

func (p *segmentPool) trim() {
	if p == nil {
		return
	}
	p.mu.Lock()
	p.droppedBytes += uint64(len(p.free)) * uint64(memSegmentSize)
	p.free = nil
	p.mu.Unlock()
}

type segmentPoolStats struct {
	freeBytes      int64
	hits           uint64
	misses         uint64
	activeBytes    int64
	retainedBytes  int64
	peakBytes      int64
	allocatedBytes uint64
	droppedBytes   uint64
	budgetBytes    int64
	overBudgetBytes int64
	peakOverBudgetBytes int64
	activeOverBudgetBytes int64
}

func (p *segmentPool) snapshot() segmentPoolStats {
	if p == nil {
		return segmentPoolStats{}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.snapshotLocked()
}

// Snapshot the global counters and per-cache ownership in one critical section.
// Never acquire cache or reader locks while holding the allocator lock.
func (p *segmentPool) snapshotWithOwners() (segmentPoolStats, map[*Cache]int64) {
	if p == nil {
		return segmentPoolStats{}, nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	st := p.snapshotLocked()
	owners := make(map[*Cache]int64, len(p.owners))
	for c, n := range p.owners {
		owners[c] = n
	}
	return st, owners
}

func (p *segmentPool) snapshotLocked() segmentPoolStats {
	free := int64(len(p.free)) * memSegmentSize
	retained := p.activeBytes + free
	var over, peakOver, activeOver int64
	if p.budgetBytes > 0 {
		over = max(int64(0), retained-p.budgetBytes)
		peakOver = max(int64(0), p.peakBytes-p.budgetBytes)
		activeOver = max(int64(0), p.activeBytes-p.budgetBytes)
	}
	return segmentPoolStats{
		freeBytes:      free,
		hits:           p.hits,
		misses:         p.misses,
		activeBytes:    p.activeBytes,
		retainedBytes:  retained,
		peakBytes:      p.peakBytes,
		allocatedBytes: p.allocatedBytes,
		droppedBytes:   p.droppedBytes,
		budgetBytes: p.budgetBytes,
		overBudgetBytes: over,
		peakOverBudgetBytes: peakOver,
		activeOverBudgetBytes: activeOver,
	}
}
