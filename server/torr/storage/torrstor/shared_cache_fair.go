package torrstor

import (
	"fmt"
	"math"
	"sort"
	"time"

	"server/log"
)

// A demand is a nominal ceiling and an estimated minimum working set.
// Equalize absolute allocations (not surplus above the floors). Inputs
// must be in stable order for deterministic single-byte remainder handling.
type allocationDemand struct {
	floor, ceiling int64
}

func fairAllocation(budget int64, demands []allocationDemand) ([]int64, bool) {
	if budget < 0 {
		return nil, false
	}
	remaining := budget
	for _, d := range demands {
		if d.floor < 0 || d.ceiling < d.floor || d.floor > remaining {
			return nil, false
		}
		remaining -= d.floor
	}
	fits := func(level int64) bool {
		left := budget
		for _, d := range demands {
			n := max(d.floor, min(level, d.ceiling))
			if n > left {
				return false
			}
			left -= n
		}
		return true
	}
	lo, hi := int64(0), budget
	for lo < hi {
		delta := hi - lo
		mid := lo + delta/2 + delta%2
		if fits(mid) {
			lo = mid
		} else {
			hi = mid - 1
		}
	}
	targets := make([]int64, len(demands))
	remaining = budget
	for i, d := range demands {
		targets[i] = max(d.floor, min(lo, d.ceiling))
		remaining -= targets[i]
	}
	for i, d := range demands {
		if remaining > 0 && targets[i] == lo && targets[i] < d.ceiling {
			targets[i]++
			remaining--
		}
	}
	return targets, true
}

// Estimate the working set as the union of whole pieces intersecting
// current reader positions and known in-flight reads. This is intentionally
// conservative for a short final piece and does not include readahead.
// Unknown read/seek ranges make the estimate unavailable, not zero.
func fairWorkingSet(windows []readerWindowSnapshot, pieceLength int64) (int64, bool) {
	if pieceLength <= 0 {
		return 0, false
	}
	var pieces []byteInterval
	add := func(begin, end int64) {
		pieces = append(pieces, byteInterval{begin: begin / pieceLength, end: (end-1)/pieceLength + 1})
	}
	for _, r := range windows {
		if !readerParticipates(r.state) {
			continue
		}
		if r.fileStart < 0 || r.fileLength <= 0 || r.fileLength > math.MaxInt64-r.fileStart {
			return 0, false
		}
		end := r.fileStart + r.fileLength
		pos := r.fileStart + min(max(int64(0), r.state.offset), r.fileLength-1)
		add(pos, pos+1)
		if r.state.inFlight > 0 {
			if r.unknownInFlight || len(r.inFlightReads) != r.state.inFlight {
				return 0, false
			}
			for _, b := range r.inFlightReads {
				if b.begin < r.fileStart || b.end > end || b.begin >= b.end {
					return 0, false
				}
				add(b.begin, b.end)
			}
		}
	}
	sort.Slice(pieces, func(i, j int) bool { return pieces[i].begin < pieces[j].begin })
	var count, end int64
	for _, p := range pieces {
		if p.end > end {
			n := p.end - max(end, p.begin)
			if n > math.MaxInt64-count {
				return 0, false
			}
			count += n
			end = p.end
		}
	}
	if count > math.MaxInt64/pieceLength {
		return 0, false
	}
	return count * pieceLength, true
}

type fairCacheSnapshot struct {
	cache *Cache
	active, nominal, floor int64
	kind string
	complete bool
}

// This snapshot is advisory only. Never block on registry, reader or
// eviction locks (logging may run during engine Close).
func (c *Cache) fairSnapshot(now time.Time, active int64, registered bool) fairCacheSnapshot {
	out := fairCacheSnapshot{cache: c, active: active, nominal: c.allocationNominal.Load(), kind: "fixed", complete: true}
	if !registered || c.isClosed.Load() || c.useDisk || !c.patchEnabled {
		return out
	}
	if !c.muReaders.TryRLock() {
		out.complete = false
		return out
	}
	readers := make([]*Reader, 0, len(c.readers))
	for r := range c.readers {
		readers = append(readers, r)
	}
	closing, idleSince := c.closingReaders, c.idleSince
	c.muReaders.RUnlock()
	if closing != 0 {
		return out
	}
	if len(readers) == 0 {
		if !idleSince.IsZero() && now.Sub(idleSince) >= idleBudgetGrace {
			out.kind = "idle"
		}
		return out
	}
	var windows []readerWindowSnapshot
	for _, r := range readers {
		if !r.mu.TryLock() {
			out.complete = false
			return out
		}
		state := r.stateSnapshotLocked()
		if readerParticipates(state) {
			if r.file == nil {
				r.mu.Unlock()
				out.complete = false
				return out
			}
			w := readerWindowSnapshot{
				state: state, fileStart: r.file.Offset(), fileLength: r.file.Length(),
				unknownInFlight: r.unknownInFlight,
			}
			for _, b := range r.activeReadRanges {
				w.inFlightReads = append(w.inFlightReads, b)
			}
			windows = append(windows, w)
		}
		r.mu.Unlock()
	}
	if len(windows) == 0 {
		return out // parked readers are not idle eviction candidates
	}
	out.kind = "active"
	out.floor, out.complete = fairWorkingSet(windows, c.pieceLength)
	return out
}

func (s *Storage) logFairAllocation(sample int64, st segmentPoolStats, owners map[*Cache]int64, registered map[*Cache]bool, registryComplete bool) {
	// Reserve the entire configured pool allowance, not just its instantaneous
	// free list. This is a conservative planning assumption, not enforcement.
	reserve := int64(s.pool.limit) * memSegmentSize
	reserve = min(reserve, st.budgetBytes)
	now := time.Now()
	snapshots := make([]fairCacheSnapshot, 0, len(owners))
	complete := registryComplete
	var attributed, fixed int64
	for c, n := range owners {
		v := c.fairSnapshot(now, n, registered[c])
		snapshots = append(snapshots, v)
		attributed += n
		if v.kind == "fixed" {
			fixed += n
		}
		complete = complete && v.complete
	}
	unattributed := st.activeBytes - attributed
	if unattributed < 0 {
		complete = false
	} else {
		fixed += unattributed
	}
	sort.Slice(snapshots, func(i, j int) bool {
		return snapshots[i].cache.hash.HexString() < snapshots[j].cache.hash.HexString()
	})
	var demands []allocationDemand
	for _, v := range snapshots {
		if v.kind == "active" {
			demands = append(demands, allocationDemand{floor: v.floor, ceiling: v.nominal})
		}
	}
	available := st.budgetBytes - reserve - fixed
	var targets []int64
	feasible := false
	reason := "ok"
	if !complete {
		reason = "incomplete_snapshot"
	} else {
		targets, feasible = fairAllocation(available, demands)
		if !feasible {
			reason = "floors_or_fixed_exceed_budget_or_ceiling"
		}
	}
	var total int64
	i := 0
	for _, v := range snapshots {
		target := int64(-1)
		if feasible {
			switch v.kind {
			case "active":
				target = targets[i]
				i++
				total += target
			case "idle":
				target = 0
			}
		}
		log.TLogln(fmt.Sprintf("[FAIR cache] storage=%p sample_ns=%d cache=%p hash=%s kind=%s active_bytes=%d nominal_bytes=%d floor_bytes=%d target_bytes=%d snapshot_complete=%v",
			s, sample, v.cache, v.cache.hash.HexString(), v.kind, v.active, v.nominal, v.floor, target, v.complete))
	}
	unassigned := int64(-1)
	if feasible {
		unassigned = available - total
	}
	log.TLogln(fmt.Sprintf("[FAIR storage] storage=%p sample_ns=%d mode=observe budget_bytes=%d pool_reserve_bytes=%d fixed_bytes=%d available_bytes=%d active_demands=%d target_bytes=%d unassigned_bytes=%d complete=%v feasible=%v reason=%s",
		s, sample, st.budgetBytes, reserve, fixed, available, len(demands), total, unassigned, complete, feasible, reason))
}
