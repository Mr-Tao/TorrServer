package torrstor

import (
	"testing"
	"time"
)

func TestSharedCacheIdleEligibility(t *testing.T) {
	c := NewCache(4<<20, nil)
	eligible := func(now time.Time) bool {
		c.evictionMu.Lock()
		defer c.evictionMu.Unlock()
		return c.idleEligibleLocked(now)
	}
	if eligible(time.Now().Add(time.Hour)) {
		t.Fatal("new cache eligible before any reader")
	}
	r := &Reader{cache: c, inFlight: 1}
	c.registerReader(r)
	r.Close()
	if eligible(time.Now().Add(time.Hour)) {
		t.Fatal("closed reader with in-flight IO eligible")
	}
	r.endIO()
	if eligible(time.Now()) {
		t.Fatal("eligible during grace")
	}
	if !eligible(time.Now().Add(idleBudgetGrace)) {
		t.Fatal("not eligible after last reader closes")
	}
	next := &Reader{cache: c}
	c.registerReader(next)
	if eligible(time.Now().Add(time.Hour)) {
		t.Fatal("registered parked reader eligible")
	}
	next.Close()
	c.isClosed.Store(true)
	if eligible(time.Now().Add(time.Hour)) {
		t.Fatal("closed cache eligible")
	}
}

func TestSharedCacheIdleTrim(t *testing.T) {
	p := &segmentPool{limit: 4, budgetBytes: 2*memSegmentSize}
	a, b, c := p.get(memSegmentSize), p.get(memSegmentSize), p.get(memSegmentSize)
	p.put(a, nil)
	if n := p.trimToBudget(); n != memSegmentSize {
		t.Fatalf("trimmed=%d", n)
	}
	p.put(b, nil)
	if n := p.trimToBudget(); n != 0 {
		t.Fatalf("trimmed within budget: %d", n)
	}
	p.put(c, nil)
	st := p.snapshot()
	if st.retainedBytes != 2*memSegmentSize || st.activeBytes != 0 ||
		st.allocatedBytes-st.droppedBytes != uint64(st.retainedBytes) {
		t.Fatalf("snapshot: %+v", st)
	}
}

func TestSharedCacheIdleRealEviction(t *testing.T) {
	t.Setenv("TS_BLOCK_POOL", "1")
	t.Setenv("TS_SHARED_CACHE_BUDGET", "3MiB")
	t.Setenv("TS_SHARED_CACHE_MODE", "observe")
	c, torr := createFullEvictionTestCache(t)
	p := c.storage.pool
	w := newIdleBudgetCoordinator(c.storage)
	other := NewCache(16<<20, c.storage)
	block := p.getFor(other, 1<<20)
	defer p.putFor(other, block, nil)

	// A new cache without readers is not a victim.
	if w.reclaimPass(time.Now().Add(time.Hour)) {
		t.Fatal("evicted from a never-used cache")
	}
	r := c.NewReader(torr.Files()[0])
	if w.reclaimPass(time.Now().Add(time.Hour)) {
		t.Fatal("evicted from an active cache")
	}
	r.Close()
	// Wait out priority refresh, which uses the same maintenance lock.
	deadline := time.Now().Add(5*time.Second)
	for p.snapshot().overBudgetBytes > 0 && time.Now().Before(deadline) {
		w.reclaimPass(time.Now().Add(idleBudgetGrace))
		time.Sleep(10*time.Millisecond)
	}
	st, owners := p.snapshotWithOwners()
	if st.retainedBytes != 3<<20 || owners[c] != 2<<20 || owners[other] != 1<<20 ||
		w.evictedBytes.Load() != 2<<20 || w.trimmedBytes.Load() != 2<<20 {
		t.Fatalf("budget result: %+v owners=%v evicted=%d trimmed=%d", st, owners, w.evictedBytes.Load(), w.trimmedBytes.Load())
	}
	if missing := torr.PieceBytesMissing(0); missing != 2<<20 {
		t.Fatalf("engine chunk state: missing=%d", missing)
	}
}

func TestSharedCacheIdleWorker(t *testing.T) {
	t.Setenv("TS_BLOCK_POOL", "1")
	t.Setenv("TS_SHARED_CACHE_BUDGET", "1MiB")
	t.Setenv("TS_SHARED_CACHE_MODE", "enforce-idle")
	s := NewStorage(4<<20)
	w := s.coordinator
	if w == nil {
		t.Fatal("worker missing")
	}
	defer func() {
		w.stop()
		select {
		case <-w.done:
		case <-time.After(5*time.Second):
			t.Error("worker did not stop")
		}
	}()
	// All ownership is unattributed: worker cannot evict it.
	var blocks [][]byte
	for i := 0; i < 5; i++ {
		blocks = append(blocks, s.pool.get(memSegmentSize))
	}
	deadline := time.Now().Add(5*time.Second)
	for w.noProgress.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(10*time.Millisecond)
	}
	if w.noProgress.Load() == 0 {
		t.Fatal("allocation did not wake worker")
	}
	for _, b := range blocks {
		s.pool.put(b, nil)
	}
	// Return wakes the worker if the overage becomes pool-only.
	for s.pool.snapshot().overBudgetBytes > 0 && time.Now().Before(deadline) {
		time.Sleep(10*time.Millisecond)
	}
	if st := s.pool.snapshot(); st.retainedBytes != 1<<20 {
		t.Fatalf("worker failed to trim: %+v", st)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if st := s.pool.snapshot(); st.retainedBytes != 0 {
		t.Fatalf("close: %+v", st)
	}
}

func TestSharedCacheIdleExactDiscardAccounting(t *testing.T) {
	m := newSegmentTestPiece(2*memSegmentSize)
	c := m.piece.cache
	c.muRemove.Lock()
	defer func() {
		c.isClosed.Store(true)
		m.Release()
		c.muRemove.Unlock()
	}()
	if _, err := m.WriteAt([]byte{1}, 0); err != nil {
		t.Fatal(err)
	}
	// A concurrent write to another segment must not hide the removal.
	_, freed, err := m.discardSegmentWithCounted(0, func(_, _ int64, cb func() error) (int, error) {
		if err := cb(); err != nil {
			return 0, err
		}
		_, err := m.WriteAt([]byte{2}, memSegmentSize)
		return 1, err
	})
	if err != nil || freed != memSegmentSize || m.allocated() != memSegmentSize {
		t.Fatalf("freed=%d allocated=%d err=%v", freed, m.allocated(), err)
	}
	_, freed, err = m.discardSegmentWithCounted(0, func(_, _ int64, cb func() error) (int, error) {
		return 0, cb()
	})
	if err != nil || freed != 0 {
		t.Fatalf("absent segment freed=%d err=%v", freed, err)
	}
}
