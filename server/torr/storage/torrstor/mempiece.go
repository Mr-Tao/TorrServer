package torrstor

import (
	"fmt"
	"io"
	"sort"
	"sync"
)

const memSegmentSize int64 = 256 << 10
const memCleanupStep int64 = 4 << 20

type MemPiece struct {
	piece *Piece

	// Segments are allocated lazily. An absent segment
	// does not consume payload memory.
	segments map[int64][]byte
	// Unique written byte ranges per segment, used for accurate Size
	// accounting when segments are discarded and re-downloaded.
	written map[int64][]writtenSpan
	bytes   int64

	lastCleanupBytes int64
	mu               sync.RWMutex
}

func NewMemPiece(p *Piece) *MemPiece {
	return &MemPiece{piece: p}
}

// The storage pointer and its pool are immutable after cache creation.
func (p *MemPiece) segmentPool() *segmentPool {
	if s := p.piece.cache.storage; s != nil {
		return s.pool
	}
	return nil
}

func (p *MemPiece) WriteAt(b []byte, off int64) (n int, err error) {
	length := p.piece.cache.pieceLength

	if off < 0 || off > length {
		return 0, io.ErrShortWrite
	}

	if int64(len(b)) > length-off {
		b = b[:int(length-off)]
		err = io.ErrShortWrite
	}
	if len(b) == 0 {
		return 0, err
	}

	p.mu.Lock()
	if p.piece.cache.isClosed.Load() {
		p.mu.Unlock()
		return 0, io.ErrClosedPipe
	}

	if p.segments == nil {
		p.segments = make(map[int64][]byte)
		p.written = make(map[int64][]writtenSpan)
	}

	wasEmpty := p.bytes == 0
	var newlyWritten int64

	for n < len(b) {
		idx := off / memSegmentSize
		seg := p.segments[idx]

		if seg == nil {
			segLength := memSegmentSize
			if remaining := length - idx*memSegmentSize; remaining < segLength {
				segLength = remaining
			}

			seg = p.segmentPool().getFor(p.piece.cache, segLength)
			p.segments[idx] = seg
			p.bytes += int64(cap(seg))
		}

		segOff := int(off % memSegmentSize)
		count := copy(seg[segOff:], b[n:])
		var added int64
		p.written[idx], added = addWrittenSpan(
			p.written[idx], int64(segOff), int64(segOff+count),
		)
		newlyWritten += added
		n += count
		off += int64(count)
	}

	// Count unique bytes, not the raw WriteAt length: a peer may
	// retransmit a chunk already present in this RAM segment.
	p.piece.noteWrite(int(newlyWritten), length)

	if wasEmpty {
		p.piece.cache.markActive(p.piece)
	}

	cleanup := wasEmpty ||
		p.bytes-p.lastCleanupBytes >= memCleanupStep

	if cleanup {
		p.lastCleanupBytes = p.bytes
	}

	p.mu.Unlock()

	if cleanup {
		go p.piece.cache.cleanPieces()
	}

	return n, err
}

func (p *MemPiece) ReadAt(b []byte, off int64) (n int, err error) {
	length := p.piece.cache.pieceLength

	if off < 0 {
		return 0, io.EOF
	}
	if len(b) == 0 {
		return 0, nil
	}
	if off >= length {
		return 0, io.EOF
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	wanted := len(b)
	if int64(wanted) > length-off {
		wanted = int(length - off)
	}

	for n < wanted {
		pos := off + int64(n)
		idx := pos / memSegmentSize
		seg := p.segments[idx]

		// Never silently manufacture an entire missing
		// segment out of zero bytes.
		if seg == nil {
			return n, io.EOF
		}

		segOff := int(pos % memSegmentSize)
		count := copy(b[n:wanted], seg[segOff:])
		n += count
	}

	p.piece.touch()

	if off+int64(len(b)) >= p.piece.meta().size {
		go p.piece.cache.cleanPieces()
	}

	if n < len(b) {
		return n, io.EOF
	}
	return n, nil
}

func (p *MemPiece) allocated() int64 {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.bytes
}

func (p *MemPiece) Release() {
	p.mu.Lock()
	defer p.mu.Unlock()

	segments := p.segments
	p.segments = nil
	for _, seg := range segments {
		p.segmentPool().putFor(p.piece.cache, seg, &p.piece.cache.isClosed)
	}
	p.written = nil
	p.bytes = 0
	p.lastCleanupBytes = 0

	p.piece.resetMeta()
	p.piece.cache.unmarkActive(p.piece.Id)
}

type discardRangeFunc func(
	begin, length int64,
	discard func() error,
) (int, error)

// DiscardSegment removes one allocated 256 KiB segment and
// invalidates its torrent chunks as one coordinated operation.
//
// The offset must be relative to the piece and segment-aligned.
// This method does not decide whether the segment is safe to
// evict from the perspective of active HTTP readers.
func (p *MemPiece) DiscardSegment(offset int64) (int, error) {
	chunks, _, err := p.discardSegmentCounted(offset)
	return chunks, err
}

func (p *MemPiece) discardSegmentCounted(offset int64) (int, int64, error) {
	if p == nil || p.piece == nil || p.piece.cache == nil {
		return 0, 0, fmt.Errorf("torrstor: invalid memory piece")
	}

	torr := p.piece.cache.getTorrent()
	if torr == nil {
		return 0, 0, fmt.Errorf("torrstor: torrent not available")
	}

	return p.discardSegmentWithCounted(
		offset,
		torr.Piece(p.piece.Id).DiscardChunkRange,
	)
}

// Separate the storage operation from the torrent API so that
// it can be tested without a running torrent client.
func (p *MemPiece) discardSegmentWith(
	offset int64,
	invalidate discardRangeFunc,
) (int, error) {
	chunks, _, err := p.discardSegmentWithCounted(offset, invalidate)
	return chunks, err
}

// Count physical capacity at the ownership transition, not by comparing
// two piece snapshots that may include concurrent writes or close.
func (p *MemPiece) discardSegmentWithCounted(
	offset int64,
	invalidate discardRangeFunc,
) (int, int64, error) {
	if p == nil || p.piece == nil ||
		p.piece.cache == nil {
		return 0, 0, fmt.Errorf("torrstor: invalid memory piece")
	}
	if invalidate == nil {
		return 0, 0, fmt.Errorf("torrstor: missing invalidator")
	}

	length := p.piece.cache.pieceLength

	if torr := p.piece.cache.getTorrent(); torr != nil && torr.Info() != nil {
		length = torr.Info().Piece(p.piece.Id).Length()
	}

	if offset < 0 ||
		offset >= length ||
		offset%memSegmentSize != 0 {
		return 0, 0, fmt.Errorf(
			"torrstor: invalid segment offset %d", offset,
		)
	}

	segmentLength := min(memSegmentSize, length-offset)
	index := offset / memSegmentSize

	var reclaimed int64
	chunks, err := invalidate(offset, segmentLength, func() error {
		p.mu.Lock()
		defer p.mu.Unlock()

		if seg, ok := p.segments[index]; ok {
			delete(p.segments, index)
			n := int64(cap(seg))
			p.bytes -= n
			reclaimed += n
			p.segmentPool().putFor(p.piece.cache, seg, &p.piece.cache.isClosed)

			// The torrent engine invalidates this segment's chunks
			// before invoking the callback. Subtract only the bytes
			// that were really written here, not the allocated size.
			p.piece.subtractWritten(writtenSpanBytes(p.written[index]))
			delete(p.written, index)
		}

		if p.bytes == 0 {
			p.segments = nil
			p.written = nil
			p.lastCleanupBytes = 0
			p.piece.clearSize()
			p.piece.cache.unmarkActive(p.piece.Id)
		} else if p.lastCleanupBytes > p.bytes {
			p.lastCleanupBytes = p.bytes
		}

		return nil
	})
	return chunks, reclaimed, err
}

// allocatedSegmentOffsets returns a stable snapshot of
// allocated segment offsets, relative to the piece.
//
// The returned slice is independent of the segments map.
func (p *MemPiece) allocatedSegmentOffsets() []int64 {
	p.mu.RLock()
	defer p.mu.RUnlock()

	offsets := make([]int64, 0, len(p.segments))

	for idx := range p.segments {
		offsets = append(offsets, idx*memSegmentSize)
	}

	sort.Slice(offsets, func(i, j int) bool {
		return offsets[i] < offsets[j]
	})

	return offsets
}

// evictableSegmentOffsets returns allocated segments outside
// all protected byte intervals.
//
// This is a snapshot-based advisory selection.
// It does not modify the cache or torrent state.
func (p *MemPiece) evictableSegmentOffsets(
	pieceStart, pieceLength, segmentSize int64,
	protected []byteInterval,
) []int64 {
	return selectEvictableRAMSegments(
		pieceStart,
		pieceLength,
		segmentSize,
		p.allocatedSegmentOffsets(),
		protected,
	)
}
