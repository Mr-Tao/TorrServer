package torrstor

import (
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"server/log"

	"server/torr/storage"

	"github.com/anacrolix/torrent/metainfo"
	ts "github.com/anacrolix/torrent/storage"
)

type Storage struct {
	storage.Storage

	caches   map[metainfo.Hash]*Cache
	capacity int64
	mu       sync.Mutex
	pool     *segmentPool // immutable; limit=0 disables reuse, not accounting
	lastRAMLog atomic.Int64
	coordinator *idleBudgetCoordinator // immutable after creation
	fairObserve bool // immutable after creation; diagnostics only
}

func NewStorage(capacity int64) *Storage {
	stor := new(Storage)
	stor.capacity = capacity
	stor.caches = make(map[metainfo.Hash]*Cache)
	budget, err := parseSharedCacheBudget(os.Getenv("TS_SHARED_CACHE_BUDGET"))
	if err != nil {
		log.TLogln("Shared RAM budget disabled:", err)
	}
	stor.pool = &segmentPool{budgetBytes: budget}
	stor.fairObserve = budget > 0 && os.Getenv("TS_SHARED_CACHE_FAIR_OBSERVE") == "1"
	if os.Getenv("TS_BLOCK_POOL") == "1" {
		stor.pool.limit = segmentPoolMaxBlocks
	}
	mode := os.Getenv("TS_SHARED_CACHE_MODE")
	if mode == "enforce-idle" && budget > 0 {
		stor.coordinator = newIdleBudgetCoordinator(stor)
		stor.pool.onPressure = stor.coordinator.signal
		go stor.coordinator.run()
	} else if mode != "" && mode != "observe" && mode != "enforce-idle" {
		log.TLogln("Unknown TS_SHARED_CACHE_MODE; using observe:", mode)
	}
	return stor
}

func (s *Storage) OpenTorrent(info *metainfo.Info, infoHash metainfo.Hash) (ts.TorrentImpl, error) {
	// capFunc := func() (int64, bool) { //	NE
	// 	return s.capacity, true //	NE
	// } //	NE
	s.mu.Lock()
	defer s.mu.Unlock()
	if ch, ok := s.caches[infoHash]; ok {
		return ch, nil
	}
	ch := NewCache(s.capacity, s)
	ch.Init(info, infoHash)
	s.caches[infoHash] = ch
	return ch, nil //	OE
	// return ts.TorrentImpl{ //	NE
	// 	Piece:    ch.Piece, //	NE
	// 	Close:    ch.Close, //	NE
	// 	Capacity: &capFunc, //	NE
	// }, nil //	NE
}

func (s *Storage) CloseHash(hash metainfo.Hash) {
	s.mu.Lock()
	ch, ok := s.caches[hash]
	if ok {
		delete(s.caches, hash)
	}
	s.mu.Unlock()
	// Cache.Close must be called without s.mu held: it calls removeCache
	// and blocks on disk/anacrolix operations
	if ok {
		ch.Close()
	}
}

func (s *Storage) Close() error {
	if s.coordinator != nil {
		// Never join a worker here: the engine may call Close while
		// holding a lock required by the worker's invalidation path.
		s.coordinator.stop()
	}
	s.mu.Lock()
	caches := make([]*Cache, 0, len(s.caches))
	for _, ch := range s.caches {
		caches = append(caches, ch)
	}
	s.caches = make(map[metainfo.Hash]*Cache)
	s.pool.trim()
	s.mu.Unlock()
	for _, ch := range caches {
		ch.Close()
	}
	return nil
}

func (s *Storage) removeCache(hash metainfo.Hash, expected *Cache) {
	s.mu.Lock()
	if s.caches[hash] == expected {
		delete(s.caches, hash)
	}
	if len(s.caches) == 0 {
		s.pool.trim()
	}
	s.mu.Unlock()
}

func (s *Storage) GetCache(hash metainfo.Hash) *Cache {
	s.mu.Lock()
	defer s.mu.Unlock()
	if cache, ok := s.caches[hash]; ok {
		return cache
	}
	return nil
}

// logRAMUsage reports a coherent ownership snapshot across all caches in
// this Storage, including caches that have been unregistered but are still
// closing. No map walk or piece locks are needed for reporting.
func (s *Storage) logRAMUsage(force bool) {
	if s == nil || s.pool == nil {
		return
	}
	now := time.Now().UnixNano()
	if !force {
		last := s.lastRAMLog.Load()
		if now-last < int64(2*time.Second) || !s.lastRAMLog.CompareAndSwap(last, now) {
			return
		}
	}
	var st segmentPoolStats
	var owners map[*Cache]int64
	if s.pool.budgetBytes > 0 {
		st, owners = s.pool.snapshotWithOwners()
	} else {
		st = s.pool.snapshot()
	}
	log.TLogln(fmt.Sprintf("[RAM storage] storage=%p active_bytes=%d free_bytes=%d retained_bytes=%d peak_bytes=%d allocated_bytes=%d dropped_bytes=%d reference_capacity_bytes=%d",
		s, st.activeBytes, st.freeBytes, st.retainedBytes, st.peakBytes, st.allocatedBytes, st.droppedBytes, s.capacity))
	if st.budgetBytes > 0 {
		s.logSharedBudget(now, st, owners)
	}
	if s.pool.limit > 0 {
		log.TLogln(fmt.Sprintf("[POOL storage] free=%d bytes hits=%d misses=%d (cumulative)", st.freeBytes, st.hits, st.misses))
	}
}
