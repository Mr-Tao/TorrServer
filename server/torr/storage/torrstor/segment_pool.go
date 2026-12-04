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
}

func (p *segmentPool) get(length int64) []byte {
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
			p.activeBytes += int64(cap(seg))
			p.mu.Unlock()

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
	p.activeBytes += n
	p.allocatedBytes += uint64(n)
	p.peakBytes = max(p.peakBytes, p.activeBytes+int64(len(p.free))*memSegmentSize)
	p.mu.Unlock()
	return seg
}

// The caller must exclusively own a block obtained from get and
// relinquish all access after put. Closing caches never refill the pool.
func (p *segmentPool) put(seg []byte, closing *atomic.Bool) {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()

	n := int64(cap(seg))
	p.activeBytes -= n
	if int64(len(seg)) == memSegmentSize && n == memSegmentSize &&
		(closing == nil || !closing.Load()) && len(p.free) < p.limit {
		p.free = append(p.free, seg)
		return
	}
	p.droppedBytes += uint64(n)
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
}

func (p *segmentPool) snapshot() segmentPoolStats {
	if p == nil {
		return segmentPoolStats{}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	free := int64(len(p.free)) * memSegmentSize
	return segmentPoolStats{
		freeBytes:      free,
		hits:           p.hits,
		misses:         p.misses,
		activeBytes:    p.activeBytes,
		retainedBytes:  p.activeBytes + free,
		peakBytes:      p.peakBytes,
		allocatedBytes: p.allocatedBytes,
		droppedBytes:   p.droppedBytes,
	}
}
