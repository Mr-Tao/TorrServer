package torrstor

import (
	"errors"
	"io"
	"sync"
	"testing"

	"server/settings"

	"github.com/anacrolix/torrent/metainfo"
)

func assertRAMUsage(t *testing.T, s *Storage, active, free int64) {
	t.Helper()
	st := s.pool.snapshot()
	if st.activeBytes != active || st.freeBytes != free ||
		st.retainedBytes != active+free ||
		st.peakBytes < st.retainedBytes ||
		st.allocatedBytes < st.droppedBytes ||
		st.allocatedBytes-st.droppedBytes != uint64(st.retainedBytes) {
		t.Fatalf("RAM ownership: %+v, want active=%d free=%d", st, active, free)
	}
}

func TestSharedRAMAccounting(t *testing.T) {
	old := settings.BTsets
	settings.BTsets = &settings.BTSets{}
	t.Cleanup(func() { settings.BTsets = old })
	for _, mode := range []string{"0", "1"} {
		t.Run(mode, func(t *testing.T) {
			t.Setenv("TS_BLOCK_POOL", mode)
			s := NewStorage(64 << 20)
			makePiece := func(id byte) (*Cache, *MemPiece) {
				c := NewCache(s.capacity, s)
				c.hash = metainfo.Hash{id}
				c.pieceLength = 2*memSegmentSize + 17
				p := &Piece{Id: 0, cache: c}
				p.mPiece = NewMemPiece(p)
				c.pieces[0] = p
				s.caches[c.hash] = c
				return c, p.mPiece
			}
			a, first := makePiece(1)
			b, second := makePiece(2)
			// Hold maintenance off so only explicit transitions affect the
			// accounting in this fixture (no live torrent engine).
			a.muRemove.Lock()
			b.muRemove.Lock()
			defer a.muRemove.Unlock()
			defer b.muRemove.Unlock()

			write := func(m *MemPiece, off int64) {
				t.Helper()
				if n, err := m.WriteAt([]byte{0xab}, off); n != 1 || err != nil {
					t.Fatalf("write: %d %v", n, err)
				}
			}
			discard := func(m *MemPiece, off int64) {
				t.Helper()
				if _, err := m.discardSegmentWith(off, func(_, _ int64, cb func() error) (int, error) {
					return 1, cb()
				}); err != nil {
					t.Fatal(err)
				}
			}
			write(first, 0)
			write(first, 0) // retransmission must not allocate a second block
			write(first, 2*memSegmentSize)
			assertRAMUsage(t, s, memSegmentSize+17, 0)
			write(second, 0)
			assertRAMUsage(t, s, 2*memSegmentSize+17, 0)
			_, owners := s.pool.snapshotWithOwners()
			if owners[a] != memSegmentSize+17 || owners[b] != memSegmentSize {
				t.Fatalf("per-cache ownership: %v", owners)
			}

			busy := errors.New("busy")
			if _, err := first.discardSegmentWith(0, func(_, _ int64, _ func() error) (int, error) {
				return 0, busy
			}); !errors.Is(err, busy) {
				t.Fatalf("discard: %v", err)
			}
			assertRAMUsage(t, s, 2*memSegmentSize+17, 0)
			discard(first, 0)
			free := int64(0)
			if mode == "1" {
				free = memSegmentSize
			}
			assertRAMUsage(t, s, memSegmentSize+17, free)
			before := s.pool.snapshot()
			write(second, memSegmentSize)
			assertRAMUsage(t, s, 2*memSegmentSize+17, 0)
			after := s.pool.snapshot()
			if mode == "1" && (after.allocatedBytes != before.allocatedBytes || after.hits != before.hits+1) {
				t.Fatal("reusing a block allocated more memory")
			}
			discard(first, 2*memSegmentSize) // short tails never enter pool
			assertRAMUsage(t, s, 2*memSegmentSize, 0)
			first.Release()
			first.Release()
			write(first, 0)
			if err := a.Close(); err != nil {
				t.Fatal(err)
			}
			assertRAMUsage(t, s, 2*memSegmentSize, 0)
			_, owners = s.pool.snapshotWithOwners()
			if len(owners) != 1 || owners[b] != 2*memSegmentSize {
				t.Fatalf("closing cache retained ownership: %v", owners)
			}
			if n, err := first.WriteAt([]byte{1}, 0); n != 0 || !errors.Is(err, io.ErrClosedPipe) {
				t.Fatalf("closed cache accepted write: %d %v", n, err)
			}
			second.Release()
			assertRAMUsage(t, s, 0, 2*free)
			if err := b.Close(); err != nil {
				t.Fatal(err)
			}
			assertRAMUsage(t, s, 0, 0)
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			assertRAMUsage(t, s, 0, 0)
		})
	}
}

func TestSharedRAMAccountingConcurrent(t *testing.T) {
	for _, limit := range []int{0, 4} {
		p := &segmentPool{limit: limit}
		var wg sync.WaitGroup
		for i := 0; i < 8; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for j := 0; j < 80; j++ {
					a := p.get(memSegmentSize)
					b := p.get(17)
					p.put(a, nil)
					p.put(b, nil)
					st := p.snapshot()
					if st.activeBytes < 0 || st.freeBytes < 0 ||
						st.retainedBytes != st.activeBytes+st.freeBytes ||
						st.allocatedBytes < st.droppedBytes ||
						st.allocatedBytes-st.droppedBytes != uint64(st.retainedBytes) ||
						st.peakBytes < st.retainedBytes {
						t.Errorf("inconsistent ownership snapshot: %+v", st)
						return
					}
				}
			}()
		}
		wg.Wait()
		st := p.snapshot()
		if st.activeBytes != 0 || st.freeBytes > int64(limit)*memSegmentSize {
			t.Fatalf("unexpected final usage: %+v", st)
		}
		p.trim()
		st = p.snapshot()
		if st.retainedBytes != 0 || st.allocatedBytes != st.droppedBytes {
			t.Fatalf("trim: %+v", st)
		}
	}
}

func TestSharedRAMAccountingStorageCloseWithWriter(t *testing.T) {
	old := settings.BTsets
	settings.BTsets = &settings.BTSets{}
	t.Cleanup(func() { settings.BTsets = old })
	t.Setenv("TS_BLOCK_POOL", "1")
	s := NewStorage(64 << 20)
	c := NewCache(s.capacity, s)
	c.hash = metainfo.Hash{3}
	c.pieceLength = 2 * memSegmentSize
	p := &Piece{Id: 0, cache: c}
	p.mPiece = NewMemPiece(p)
	c.pieces[0] = p
	s.caches[c.hash] = c
	c.muRemove.Lock()
	defer c.muRemove.Unlock()

	if _, err := p.WriteAt([]byte{1}, 0); err != nil {
		t.Fatal(err)
	}
	s.pool.put(s.pool.get(memSegmentSize), nil)
	assertRAMUsage(t, s, memSegmentSize, memSegmentSize)

	started := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		close(started)
		for i := 0; i < 1000; i++ {
			_, err := p.WriteAt([]byte{2}, memSegmentSize)
			if err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()
	<-started
	err := s.Close()
	writeErr := <-done
	if err != nil {
		t.Fatal(err)
	}
	if writeErr != nil && !errors.Is(writeErr, io.ErrClosedPipe) {
		t.Fatal(writeErr)
	}
	assertRAMUsage(t, s, 0, 0)
	if _, err := p.WriteAt([]byte{3}, 0); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("late write: %v", err)
	}
	assertRAMUsage(t, s, 0, 0)
}
