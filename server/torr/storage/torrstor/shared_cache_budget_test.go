package torrstor

import (
	"sync"
	"testing"
)

func TestSharedCacheBudgetParsing(t *testing.T) {
	for _, tc := range []struct {
		raw string
		want int64
		bad bool
	}{
		{"", 0, false}, {"0", 0, false}, {"72MiB", 72<<20, false},
		{"1MiB", 1<<20, false}, {"0MiB", 0, true}, {"-1MiB", 0, true},
		{"72", 0, true}, {"72MB", 0, true}, {"1.5MiB", 0, true},
		{"+1MiB", 0, true}, {" 72MiB", 0, true}, {"8796093022208MiB", 0, true},
	} {
		got, err := parseSharedCacheBudget(tc.raw)
		if got != tc.want || (err != nil) != tc.bad {
			t.Errorf("%q: got %d, %v; want %d, bad=%v", tc.raw, got, err, tc.want, tc.bad)
		}
	}
	t.Setenv("TS_SHARED_CACHE_BUDGET", "72MiB")
	if got := NewStorage(64<<20).pool.snapshot().budgetBytes; got != 72<<20 {
		t.Fatalf("configured budget=%d", got)
	}
}

func TestSharedCacheBudgetObserve(t *testing.T) {
	const S = memSegmentSize
	for _, limit := range []int{0, 2} {
		p := &segmentPool{limit: limit, budgetBytes: 2*S}
		a, b := new(Cache), new(Cache)
		check := func(active, free, over, activeOver, peakOver, aBytes, bBytes int64) {
			t.Helper()
			st, owners := p.snapshotWithOwners()
			if st.activeBytes != active || st.freeBytes != free ||
				st.retainedBytes != active+free || st.overBudgetBytes != over ||
				st.activeOverBudgetBytes != activeOver || st.peakOverBudgetBytes != peakOver ||
				owners[a] != aBytes || owners[b] != bBytes ||
				owners[a]+owners[b] != active {
				t.Fatalf("snapshot: %+v owners=%v", st, owners)
			}
		}
		x := p.getFor(a, S)
		y := p.getFor(b, S)
		check(2*S, 0, 0, 0, 0, S, S)
		z := p.getFor(b, S) // observation must not reject allocation
		check(3*S, 0, S, S, S, S, 2*S)
		p.putFor(a, x, nil)
		if limit > 0 {
			check(2*S, S, S, 0, S, 0, 2*S)
			x = p.getFor(a, S)
			check(3*S, 0, S, S, S, S, 2*S)
			p.putFor(a, x, nil)
		} else {
			check(2*S, 0, 0, 0, S, 0, 2*S)
		}
		b.isClosed.Store(true)
		p.putFor(b, y, &b.isClosed)
		p.putFor(b, z, &b.isClosed)
		p.trim()
		check(0, 0, 0, 0, S, 0, 0)
		_, owners := p.snapshotWithOwners()
		if len(owners) != 0 {
			t.Fatal("empty owner retained")
		}
	}
}

func TestSharedCacheBudgetConcurrentOwners(t *testing.T) {
	p := &segmentPool{limit: 4, budgetBytes: 2*memSegmentSize}
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		c := new(Cache)
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 80; j++ {
				a := p.getFor(c, memSegmentSize)
				b := p.getFor(c, 17)
				st, owners := p.snapshotWithOwners()
				var sum int64
				for _, n := range owners {
					if n <= 0 {
						t.Errorf("nonpositive owner: %d", n)
					}
					sum += n
				}
				if sum != st.activeBytes || st.overBudgetBytes != max(int64(0), st.retainedBytes-st.budgetBytes) {
					t.Errorf("inconsistent snapshot: %+v owner sum=%d", st, sum)
				}
				p.putFor(c, a, nil)
				p.putFor(c, b, nil)
			}
		}()
	}
	wg.Wait()
	p.trim()
	st, owners := p.snapshotWithOwners()
	if st.retainedBytes != 0 || len(owners) != 0 || st.allocatedBytes != st.droppedBytes {
		t.Fatalf("final: %+v owners=%v", st, owners)
	}
}

func TestSharedCacheBudgetReaderActivity(t *testing.T) {
	c := &Cache{readers: map[*Reader]struct{}{
		&Reader{isUse: true}: {},
		&Reader{isUse: false}: {},
		&Reader{isClosed: true, inFlight: 2}: {},
		&Reader{isClosed: true}: {},
	}}
	if got := c.readerActivity(); got != (cacheReaderActivity{registered: 4, participating: 2, inFlight: 2, complete: true}) {
		t.Fatalf("activity=%+v", got)
	}
}

func TestSharedCacheBudgetBusyReaderActivity(t *testing.T) {
	r := &Reader{isUse: true}
	c := &Cache{readers: map[*Reader]struct{}{r: {}}}
	r.mu.Lock()
	got := c.readerActivity()
	r.mu.Unlock()
	if got.complete || got.registered != 1 {
		t.Fatalf("busy reader snapshot: %+v", got)
	}
	c.muReaders.Lock()
	got = c.readerActivity()
	c.muReaders.Unlock()
	if got.complete {
		t.Fatalf("busy registry reported complete activity: %+v", got)
	}
}
