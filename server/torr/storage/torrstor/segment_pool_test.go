package torrstor

import (
	"bytes"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/anacrolix/torrent/metainfo"
)

func TestSegmentPoolBoundAndZeroing(t *testing.T) {
	p := &segmentPool{limit: 2}
	a, b, c := p.get(memSegmentSize), p.get(memSegmentSize), p.get(memSegmentSize)
	a[0], b[0], c[0] = 0xa5, 0x5a, 0xff
	p.put(a, nil)
	p.put(b, nil)
	p.put(c, nil)
	p.put(p.get(17), nil)
	if got := p.snapshot().freeBytes; got != 2*memSegmentSize {
		t.Fatalf("reserve = %d, want %d", got, 2*memSegmentSize)
	}
	reused := p.get(memSegmentSize)
	if &reused[0] != &b[0] {
		t.Fatal("expected LIFO reuse")
	}
	if !bytes.Equal(reused, make([]byte, len(reused))) {
		t.Fatal("recycled block contains stale data")
	}
	if got := p.get(17); len(got) != 17 || cap(got) != 17 {
		t.Fatalf("tail segment len=%d cap=%d", len(got), cap(got))
	}
	if got := p.snapshot(); got.hits != 1 || got.misses != 3 || got.freeBytes != memSegmentSize {
		t.Fatalf("unexpected pool stats: %+v", got)
	}
	p.trim()
	if got := p.snapshot().freeBytes; got != 0 {
		t.Fatalf("trim retained %d bytes", got)
	}
}

func TestSegmentPoolConcurrentReuse(t *testing.T) {
	p := &segmentPool{limit: 4}
	var wg sync.WaitGroup
	for worker := 0; worker < 8; worker++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				seg := p.get(memSegmentSize)
				if seg[0] != 0 || seg[len(seg)-1] != 0 {
					t.Errorf("worker %d got uncleared block", worker)
					return
				}
				seg[0], seg[len(seg)-1] = byte(worker+1), byte(i+1)
				p.put(seg, nil)
			}
		}(worker)
	}
	wg.Wait()
	if got := p.snapshot().freeBytes; got > 4*memSegmentSize {
		t.Fatalf("pool exceeds bound: %d", got)
	}
}

func TestSegmentPoolClose(t *testing.T) {
	t.Setenv("TS_BLOCK_POOL", "1")
	s := NewStorage(64 << 20)
	c := NewCache(s.capacity, s)
	hash := metainfo.Hash{1}
	s.caches[hash] = c
	s.pool.put(s.pool.get(memSegmentSize), &c.isClosed)
	late := s.pool.get(memSegmentSize)
	s.pool.put(s.pool.get(memSegmentSize), &c.isClosed)
	c.isClosed.Store(true)
	s.removeCache(hash, c)
	s.pool.put(late, &c.isClosed)
	if got := s.pool.snapshot().freeBytes; got != 0 {
		t.Fatalf("last cache removal retained %d", got)
	}
	// A closing cache cannot replenish the reserve even after another opens.
	var closing atomic.Bool
	closing.Store(true)
	s.pool.put(s.pool.get(memSegmentSize), &closing)
	if got := s.pool.snapshot().freeBytes; got != 0 {
		t.Fatalf("late return retained %d", got)
	}
	s.pool.put(s.pool.get(memSegmentSize), nil)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if got := s.pool.snapshot().freeBytes; got != 0 {
		t.Fatalf("storage close retained %d", got)
	}
}

func TestMemPiecePoolReuseAndAccounting(t *testing.T) {
	t.Setenv("TS_BLOCK_POOL", "1")
	s := NewStorage(64 << 20)
	first := newSegmentTestPiece(2 * memSegmentSize)
	second := newSegmentTestPiece(2 * memSegmentSize)
	first.piece.cache.storage = s
	second.piece.cache.storage = s
	first.piece.cache.muRemove.Lock()
	defer first.piece.cache.muRemove.Unlock()
	second.piece.cache.muRemove.Lock()
	defer second.piece.cache.muRemove.Unlock()

	data := bytes.Repeat([]byte{0xa5}, 16<<10)
	if _, err := first.WriteAt(data, 0); err != nil {
		t.Fatal(err)
	}
	old := &first.segments[0][0]
	busy := errors.New("busy")
	if _, err := first.discardSegmentWith(0, func(_, _ int64, _ func() error) (int, error) {
		return 0, busy
	}); !errors.Is(err, busy) {
		t.Fatalf("rejected discard: %v", err)
	}
	if s.pool.snapshot().freeBytes != 0 || first.allocated() != memSegmentSize {
		t.Fatal("rejected discard transferred ownership")
	}
	if _, err := first.discardSegmentWith(0, func(_, _ int64, cb func() error) (int, error) {
		return 1, cb()
	}); err != nil {
		t.Fatal(err)
	}
	if first.allocated() != 0 || first.piece.meta().size != 0 {
		t.Fatal("discard did not reset active accounting")
	}
	if n, err := first.ReadAt(make([]byte, 1), 0); n != 0 || err != io.EOF {
		t.Fatalf("evicted segment still readable: %d %v", n, err)
	}
	if _, err := second.WriteAt([]byte{0x42}, 32); err != nil {
		t.Fatal(err)
	}
	if &second.segments[0][0] != old {
		t.Fatal("expected reuse across caches")
	}
	got := make([]byte, len(data))
	if n, err := second.ReadAt(got, 0); n != len(got) || err != nil {
		t.Fatalf("read: %d %v", n, err)
	}
	want := make([]byte, len(data))
	want[32] = 0x42
	if !bytes.Equal(got, want) {
		t.Fatal("recycled segment leaked old data")
	}
	if second.piece.meta().size != 1 || second.allocated() != memSegmentSize {
		t.Fatal("incorrect logical or physical byte accounting")
	}
	second.Release()
	if second.piece.meta().size != 0 || second.allocated() != 0 || s.pool.snapshot().freeBytes != memSegmentSize {
		t.Fatal("release did not return block and reset accounting")
	}
}

func TestSegmentPoolOptIn(t *testing.T) {
	t.Setenv("TS_BLOCK_POOL", "0")
	if p := NewStorage(64<<20).pool; p == nil || p.limit != 0 {
		t.Fatal("reuse unexpectedly enabled or accounting missing")
	}
	t.Setenv("TS_BLOCK_POOL", "1")
	if p := NewStorage(64<<20).pool; p == nil || p.limit != segmentPoolMaxBlocks {
		t.Fatal("pool not enabled with expected cap")
	}
}

// Isolate allocation/reuse cost from asynchronous eviction and network I/O.
// Eight simultaneous segment allocations followed by eight releases.
func BenchmarkSegmentPool(b *testing.B) {
	for _, enabled := range []bool{false, true} {
		name := "disabled"
		p := &segmentPool{} // production allocator with reuse disabled
		if enabled {
			name = "enabled"
			p = &segmentPool{limit: segmentPoolMaxBlocks}
		}
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			owner := new(Cache)
			var segs [8][]byte
			for i := 0; i < b.N; i++ {
				for j := range segs {
					segs[j] = p.getFor(owner, memSegmentSize)
					segs[j][0] = byte(i)
				}
				for j, seg := range segs {
					p.putFor(owner, seg, nil)
					segs[j] = nil
				}
			}
		})
	}
}
