package torrstor

import (
	"sync"
	"sync/atomic"
)

// Keep a bounded reserve of full-size RAM segments per Storage, separate
// from the active cache budget. Short tail segments are never pooled.
const segmentPoolMaxBlocks = 32 // 8 MiB at 256 KiB per segment

type segmentPool struct {
	mu     sync.Mutex
	free   [][]byte
	limit  int
	hits   uint64
	misses uint64
}

func (p *segmentPool) get(length int64) []byte {
	if p == nil || length != memSegmentSize {
		return make([]byte, int(length))
	}

	p.mu.Lock()
	n := len(p.free)
	if n == 0 {
		p.misses++
		p.mu.Unlock()
		return make([]byte, int(length))
	}
	seg := p.free[n-1]
	p.free[n-1] = nil
	p.free = p.free[:n-1]
	p.hits++
	p.mu.Unlock()

	// ReadAt currently permits reads of unwritten bytes within an allocated
	// segment. Preserve make([]byte)'s zero-initialization semantics even
	// when responsive/preload readers are enabled.
	clear(seg)
	return seg
}

// The caller must exclusively own seg and relinquish all access after put.
// Check closing while holding the pool lock so a late eviction cannot
// refill the reserve after the final cache has been unregistered.
func (p *segmentPool) put(seg []byte, closing *atomic.Bool) {
	if p == nil || int64(len(seg)) != memSegmentSize || int64(cap(seg)) != memSegmentSize {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if (closing != nil && closing.Load()) || len(p.free) >= p.limit {
		return
	}
	p.free = append(p.free, seg)
}

func (p *segmentPool) trim() {
	if p == nil {
		return
	}
	p.mu.Lock()
	p.free = nil
	p.mu.Unlock()
}

type segmentPoolStats struct {
	freeBytes int64
	hits      uint64
	misses    uint64
}

func (p *segmentPool) snapshot() segmentPoolStats {
	if p == nil {
		return segmentPoolStats{}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return segmentPoolStats{int64(len(p.free)) * memSegmentSize, p.hits, p.misses}
}
