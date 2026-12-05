package torrstor

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"
	"github.com/anacrolix/torrent/storage"
)

// A storage backend with no downloaded pieces.
type cancelWaitStorage struct{}

func (*cancelWaitStorage) OpenTorrent(
	*metainfo.Info, metainfo.Hash,
) (storage.TorrentImpl, error) {
	return &cancelWaitTorrentStorage{}, nil
}

func (*cancelWaitStorage) Close() error {
	return nil
}

type cancelWaitTorrentStorage struct{}

func (*cancelWaitTorrentStorage) Piece(
	metainfo.Piece,
) storage.PieceImpl {
	return cancelWaitPiece{}
}

func (*cancelWaitTorrentStorage) Close() error {
	return nil
}

type cancelWaitPiece struct{}

func (cancelWaitPiece) ReadAt([]byte, int64) (int, error) {
	return 0, io.EOF
}

func (cancelWaitPiece) WriteAt(b []byte, _ int64) (int, error) {
	return len(b), nil
}

func (cancelWaitPiece) MarkComplete() error {
	return nil
}

func (cancelWaitPiece) MarkNotComplete() error {
	return nil
}

func (cancelWaitPiece) Completion() storage.Completion {
	return storage.Completion{
		Complete: false,
		Ok:       true,
	}
}

func newCancelWaitReaderFixture(t *testing.T) (*Cache, *torrent.File) {
	t.Helper()
	const (
		pieceSize int64 = 16 << 10
		fileSize  int64 = 1 << 20
	)

	info := metainfo.Info{
		Name:        "unavailable.bin",
		Length:      fileSize,
		PieceLength: pieceSize,
		Pieces:      make([]byte, int(fileSize/pieceSize)*20),
	}

	infoBytes, err := bencode.Marshal(info)
	if err != nil {
		t.Fatal(err)
	}

	mi := &metainfo.MetaInfo{InfoBytes: infoBytes}

	cfg := torrent.NewDefaultClientConfig()
	cfg.ListenHost = func(string) string {
		return "127.0.0.1"
	}
	cfg.ListenPort = 0
	cfg.NoDHT = true
	cfg.DisableUTP = true
	cfg.DisableIPv6 = true
	cfg.DisablePEX = true
	cfg.DisableTrackers = true
	cfg.NoDefaultPortForwarding = true
	cfg.DefaultStorage = &cancelWaitStorage{}

	client, err := torrent.NewClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.Close() })

	torr, _, err := client.AddTorrentSpec(
		torrent.TorrentSpecFromMetaInfo(mi),
	)
	if err != nil {
		t.Fatal(err)
	}

	files := torr.Files()
	if len(files) != 1 {
		t.Fatalf("got %d files, want 1", len(files))
	}

	// This cache manages the wrapper reader only.
	// The torrent itself uses the empty test storage.
	c := NewCache(128<<10, nil)
	c.pieceLength = pieceSize
	c.readerReadAheadPercent = 95
	return c, files[0]
}

func TestCloseReaderCancelsBlockedTorrentRead(t *testing.T) {
	c, file := newCancelWaitReaderFixture(t)
	fileSize := file.Length()
	r := c.NewReader(file)
	defer c.CloseReader(r)

	type result struct {
		n   int
		err error
	}

	done := make(chan result, 1)

	go func() {
		buf := make([]byte, 1024)
		n, err := r.Read(buf)
		done <- result{n, err}
	}()

	// Wait until the wrapper has registered its read.
	deadline := time.NewTimer(3 * time.Second)
	defer deadline.Stop()

	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()

waitForRead:
	for {
		if r.stateSnapshot().inFlight > 0 {
			break waitForRead
		}

		select {
		case got := <-done:
			t.Fatalf("read finished unexpectedly: %+v", got)

		case <-ticker.C:

		case <-deadline.C:
			t.Fatal("read did not start")
		}
	}

	// No piece is available, so the read should remain blocked.
	select {
	case got := <-done:
		t.Fatalf("read finished before close: %+v", got)

	case <-time.After(50 * time.Millisecond):
	}

	// Verify that a real blocked Read() protects only its
	// registered byte range, not the entire file.
	state, ranges, unknown := r.stateWithReadsSnapshot()

	if state.inFlight != 1 {
		t.Fatalf("inFlight = %d, want 1", state.inFlight)
	}

	if unknown {
		t.Fatal("ordinary blocked Read protects the entire file")
	}

	wantRange := byteInterval{
		begin: file.Offset(),
		end:   file.Offset() + 1024,
	}

	if len(ranges) != 1 || ranges[0] != wantRange {
		t.Fatalf(
			"in-flight ranges = %v, want [%v]",
			ranges, wantRange,
		)
	}

	// The reader is blocked in the first 256 KiB segment.
	// A distant segment at offset 512 KiB must remain
	// eligible for eviction.
	farOffset := 2 * memSegmentSize

	var candidates []int64

	err := c.withStableReaderWindows(
		func(protected []byteInterval) error {
			candidates = selectEvictableRAMSegments(
				0,
				fileSize,
				memSegmentSize,
				[]int64{0, farOffset},
				protected,
			)
			return nil
		},
	)
	if err != nil {
		t.Fatal(err)
	}

	if len(candidates) != 1 || candidates[0] != farOffset {
		t.Fatalf(
			"evictable segments = %v, want [%d]",
			candidates, farOffset,
		)
	}

	// This synthetic cache has no torrent storage of its own.
	// Suppress background priority maintenance during teardown.
	c.isClosed.Store(true)

	// This must cancel the underlying ReadContext().
	c.CloseReader(r)

	select {
	case got := <-done:
		if got.n != 0 || !errors.Is(got.err, context.Canceled) {
			t.Fatalf(
				"read after close: n=%d err=%v",
				got.n, got.err,
			)
		}

	case <-time.After(3 * time.Second):
		t.Fatal("torrent read remained blocked after close")
	}

	// The final in-flight operation has finished.
	// The wrapper must now be unregistered.
	c.muReaders.RLock()
	_, registered := c.readers[r]
	c.muReaders.RUnlock()

	if registered {
		t.Fatal("closed reader remained registered")
	}
}

// Cancel a real HTTP connection while ServeContent is waiting on unavailable
// torrent data. No explicit reader close may be needed to unblock the read.
func TestHTTPDisconnectCancelsBlockedTorrentRead(t *testing.T) {
	c, file := newCancelWaitReaderFixture(t)
	ready := make(chan *Reader, 1)
	handlerDone := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		defer close(handlerDone)
		r := c.NewReaderContext(req.Context(), file)
		defer c.CloseReader(r)
		ready <- r
		w.Header().Set("Content-Type", "application/octet-stream")
		http.ServeContent(w, req, "unavailable.bin", time.Unix(1, 0), r)
	}))
	ctx, cancel := context.WithCancel(context.Background())
	defer func() {
		cancel()
		// Also unblock the handler if the regression test fails.
		c.isClosed.Store(true)
		for _, r := range c.readersSnapshot() {
			c.CloseReader(r)
		}
		server.Close()
	}()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		resp, err := server.Client().Do(req)
		if err == nil {
			defer resp.Body.Close()
			_, _ = io.Copy(io.Discard, resp.Body)
		}
	}()

	var r *Reader
	select {
	case r = <-ready:
	case <-time.After(3 * time.Second):
		t.Fatal("HTTP handler did not start")
	}
	deadline := time.Now().Add(3 * time.Second)
	for {
		_, ranges, _ := r.stateWithReadsSnapshot()
		if len(ranges) > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("HTTP reader did not enter Read")
		}
		select {
		case <-handlerDone:
			t.Fatal("HTTP handler returned before cancellation")
		case <-time.After(time.Millisecond):
		}
	}

	select {
	case <-handlerDone:
		t.Fatal("HTTP handler returned before cancellation")
	case <-time.After(50 * time.Millisecond):
	}

	// Prevent priority maintenance for this synthetic cache.
	c.isClosed.Store(true)
	cancel()
	select {
	case <-handlerDone:
	case <-time.After(3 * time.Second):
		t.Fatal("HTTP disconnect did not unblock ServeContent")
	}
	if c.Readers() != 0 || r.stateSnapshot().inFlight != 0 {
		t.Fatal("HTTP reader did not drain and unregister")
	}
}
