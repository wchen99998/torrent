package torrent

import (
	"context"
	"crypto/sha256"
	"io"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	g "github.com/anacrolix/generics"
	"github.com/go-quicktest/qt"

	"github.com/anacrolix/torrent/bencode"
	peerWire "github.com/anacrolix/torrent/internal/peer-wire"
	"github.com/anacrolix/torrent/internal/testutil"
	"github.com/anacrolix/torrent/merkle"
	"github.com/anacrolix/torrent/metainfo"
	pp "github.com/anacrolix/torrent/peer_protocol"
	"github.com/anacrolix/torrent/storage"
	infohash_v2 "github.com/anacrolix/torrent/types/infohash-v2"
)

type priorityCheckStorage struct {
	mu       sync.Mutex
	released bool
	data     []byte
	onRel    func(fileIndex int)
}

func (s *priorityCheckStorage) OpenTorrent(_ context.Context, info *metainfo.Info, _ metainfo.Hash) (storage.TorrentImpl, error) {
	s.mu.Lock()
	if len(s.data) == 0 {
		s.data = make([]byte, info.TotalLength())
	}
	s.mu.Unlock()
	return storage.TorrentImpl{
		Piece: func(p metainfo.Piece) storage.PieceImpl {
			return &priorityCheckPiece{s: s, p: p}
		},
		MarkFileReleased: func(fileIndex int) error {
			if s.onRel != nil {
				s.onRel(fileIndex)
			}
			s.mu.Lock()
			s.released = true
			s.mu.Unlock()
			return nil
		},
		FileState: func(fileIndex int) (storage.FileState, error) {
			s.mu.Lock()
			defer s.mu.Unlock()
			return storage.FileState{Released: s.released}, nil
		},
	}, nil
}

type priorityCheckPiece struct {
	s *priorityCheckStorage
	p metainfo.Piece
}

func (p *priorityCheckPiece) ReadAt(b []byte, off int64) (int, error) {
	p.s.mu.Lock()
	defer p.s.mu.Unlock()
	if p.s.released {
		return 0, storage.ErrFileReleased
	}
	start := p.p.Offset() + off
	n := copy(b, p.s.data[start:p.p.Offset()+p.p.Length()])
	if n < len(b) {
		return n, io.EOF
	}
	return n, nil
}

func (p *priorityCheckPiece) WriteAt(b []byte, off int64) (int, error) {
	p.s.mu.Lock()
	defer p.s.mu.Unlock()
	start := p.p.Offset() + off
	return copy(p.s.data[start:], b), nil
}

func (p *priorityCheckPiece) MarkComplete() error    { return nil }
func (p *priorityCheckPiece) MarkNotComplete() error { return nil }
func (p *priorityCheckPiece) Completion() storage.Completion {
	p.s.mu.Lock()
	defer p.s.mu.Unlock()
	if p.s.released {
		// Evicted tieredstore piece reports incomplete after release (F08).
		return storage.Completion{Ok: true, Complete: false}
	}
	return storage.Completion{Ok: true, Complete: true}
}

func TestReleaseStorageClearsPriorityBeforeMarkFileReleased(t *testing.T) {
	spec := testutil.Torrent{
		Name:  "evict",
		Files: []testutil.File{{Name: "a.bin", Data: "aaaa"}},
	}
	mi, _ := spec.Generate(4)
	var prioAtRelease atomic.Int32
	var tor *Torrent
	st := &priorityCheckStorage{
		data: []byte("aaaa"),
		onRel: func(fileIndex int) {
			prioAtRelease.Store(int32(tor.Files()[fileIndex].Priority()))
		},
	}

	cfg := TestingConfig(t)
	cfg.DefaultStorage = st
	cl, err := NewClient(cfg)
	qt.Assert(t, qt.IsNil(err))
	defer cl.Close()

	tor, err = cl.AddTorrent(&mi)
	qt.Assert(t, qt.IsNil(err))
	f := tor.Files()[0]
	f.SetPriority(PiecePriorityHigh)
	qt.Assert(t, qt.Equals(f.Priority(), PiecePriorityHigh))

	qt.Assert(t, qt.IsNil(f.ReleaseStorage()))
	// File priority must already have been PiecePriorityNone BEFORE MarkFileReleased ran.
	qt.Check(t, qt.Equals(PiecePriority(prioAtRelease.Load()), PiecePriorityNone))
	qt.Check(t, qt.Equals(f.Priority(), PiecePriorityNone))
	// Piece must not be re-queued as wanted even though Completion() now returns Complete=false.
	qt.Check(t, qt.Equals(tor.PieceState(0).Priority, PiecePriorityNone))
}

func TestV2DuplicatePiecesRootPopulatesAllMatchingFiles(t *testing.T) {
	const pieceLen = 16 << 10
	data := make([]byte, 2*pieceLen)
	for i := range data {
		data[i] = byte((i + 7) % 251)
	}
	h0 := sha256.Sum256(data[:pieceLen])
	h1 := sha256.Sum256(data[pieceLen:])
	pieceHashes := [][32]byte{h0, h1}
	piecesRoot := infohash_v2.T(merkle.RootWithPadHash(pieceHashes, metainfo.HashForPiecePad(pieceLen)))

	info := &metainfo.Info{
		Name:        "v2dup",
		PieceLength: pieceLen,
		MetaVersion: 2,
		FileTree: metainfo.FileTree{
			Dir: map[string]metainfo.FileTree{
				"dup1.bin": {
					File: metainfo.FileTreeFile{
						Length:     int64(len(data)),
						PiecesRoot: string(piecesRoot[:]),
					},
				},
				"dup2.bin": {
					File: metainfo.FileTreeFile{
						Length:     int64(len(data)),
						PiecesRoot: string(piecesRoot[:]),
					},
				},
			},
		},
	}
	infoBytes, err := bencode.Marshal(info)
	qt.Assert(t, qt.IsNil(err))
	mi := &metainfo.MetaInfo{InfoBytes: infoBytes}

	cfg := TestingConfig(t)
	cfg.DefaultStorage = storage.NewFileOpts(storage.NewFileClientOpts{
		ClientBaseDir:   t.TempDir(),
		PieceCompletion: storage.NewMapPieceCompletion(),
		UsePartFiles:    g.Some(false),
		DisableMmap:     true,
		KeepFileModes:   true,
	})
	cl, err := NewClient(cfg)
	qt.Assert(t, qt.IsNil(err))
	defer cl.Close()

	tor, err := cl.AddTorrent(mi)
	qt.Assert(t, qt.IsNil(err))
	<-tor.GotInfo()
	qt.Assert(t, qt.HasLen(tor.Files(), 2))

	msg := pp.Message{
		Type:       pp.Hashes,
		PiecesRoot: piecesRoot,
		Length:     2,
		Hashes:     pieceHashes,
	}
	cn := &PeerConn{
		wireState: new(peerWire.NewState()),
		cl:        cl,
		t:         tor,
	}
	cn.wireState.SentHashRequest(peerWire.HashRequestFromMessage(&msg))

	tor.cl.lock()
	err = cn.onReadHashes(&msg)
	tor.cl.unlock()
	qt.Assert(t, qt.IsNil(err))
	qt.Assert(t, qt.IsTrue(slices.Collect(cn.wireState.OutstandingHashRequests()) == nil))

	// Both files sharing piecesRoot must receive their piece hashes and become requestable.
	for _, f := range tor.Files() {
		qt.Check(t, qt.DeepEquals(tor.pieces[f.BeginPieceIndex()].hashV2.Load(), &pieceHashes[0]))
		qt.Check(t, qt.DeepEquals(tor.pieces[f.BeginPieceIndex()+1].hashV2.Load(), &pieceHashes[1]))
	}
}

func TestV2PieceHashConcurrentWriteAndVerifyNoRaceOrDeadlock(t *testing.T) {
	// Build a minimal 2-piece v2 torrent (32 KiB file, 16 KiB piece length).
	const pieceLen = 16 << 10
	data := make([]byte, 2*pieceLen)
	for i := range data {
		data[i] = byte(i % 251)
	}
	// 16 KiB == merkle.BlockSize, so each 1-block piece hash is sha256.Sum256(block).
	h0 := sha256.Sum256(data[:pieceLen])
	h1 := sha256.Sum256(data[pieceLen:])
	pieceHashes := [][32]byte{h0, h1}
	root := infohash_v2.T(merkle.RootWithPadHash(pieceHashes, metainfo.HashForPiecePad(pieceLen)))

	info := &metainfo.Info{
		Name:        "v2test",
		PieceLength: pieceLen,
		MetaVersion: 2,
		FileTree: metainfo.FileTree{
			Dir: map[string]metainfo.FileTree{
				"file.bin": {
					File: metainfo.FileTreeFile{
						Length:     int64(len(data)),
						PiecesRoot: string(root[:]),
					},
				},
			},
		},
	}
	infoBytes, err := bencode.Marshal(info)
	qt.Assert(t, qt.IsNil(err))
	mi := &metainfo.MetaInfo{InfoBytes: infoBytes}

	cfg := TestingConfig(t)
	cfg.DefaultStorage = storage.NewFileOpts(storage.NewFileClientOpts{
		ClientBaseDir:   t.TempDir(),
		PieceCompletion: storage.NewMapPieceCompletion(),
		UsePartFiles:    g.Some(false),
		DisableMmap:     true,
		KeepFileModes:   true,
	})
	cl, err := NewClient(cfg)
	qt.Assert(t, qt.IsNil(err))
	defer cl.Close()

	tor, err := cl.AddTorrent(mi)
	qt.Assert(t, qt.IsNil(err))
	<-tor.GotInfo()

	// Prepare compact layer bytes.
	var layerBytes []byte
	layerBytes = append(layerBytes, h0[:]...)
	layerBytes = append(layerBytes, h1[:]...)
	layers := map[string]string{string(root[:]): string(layerBytes)}

	// 1. P1-02: Concurrent chunk writes + AddPieceLayers under -race.
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for range 20 {
			_ = tor.writeChunk(0, 0, data[:defaultChunkSize])
		}
	}()
	go func() {
		defer wg.Done()
		for range 20 {
			errs := tor.AddPieceLayers(layers)
			qt.Check(t, qt.HasLen(errs, 0))
		}
	}()
	wg.Wait()

	// 2. P1-03: Block a pending write on piece 0, trigger VerifyData (spawns hasher),
	// concurrently run AddPieceLayers under cl.lock(), then release pending write.
	// Must complete without storageLock / cl.lock deadlock!
	tor.cl.lock()
	pw := tor.piece(0).incrementPendingWrites()
	tor.cl.unlock()

	verifyDone := make(chan error, 1)
	go func() {
		verifyDone <- tor.Piece(0).VerifyData()
	}()
	// Give the piece hasher time to block in waitNoPendingWrites().
	time.Sleep(30 * time.Millisecond)

	layersDone := make(chan []error, 1)
	go func() {
		layersDone <- tor.AddPieceLayers(layers)
	}()

	// AddPieceLayers MUST complete even while the pending write is still blocked!
	select {
	case errs := <-layersDone:
		qt.Assert(t, qt.HasLen(errs, 0))
	case <-time.After(2 * time.Second):
		pw.decrementPendingWrites()
		t.Fatal("AddPieceLayers deadlocked with hasher waiting on pending writes")
	}

	pw.decrementPendingWrites()
	select {
	case err := <-verifyDone:
		qt.Assert(t, qt.IsNil(err))
	case <-time.After(2 * time.Second):
		t.Fatal("VerifyData did not complete after pending write finished")
	}
}

func TestActiveWebSeedsGauge(t *testing.T) {
	spec := testutil.Torrent{
		Name:  "ws",
		Files: []testutil.File{{Name: "a.bin", Data: "aaaa"}},
	}
	mi, _ := spec.Generate(4)
	cfg := TestingConfig(t)
	cl, err := NewClient(cfg)
	qt.Assert(t, qt.IsNil(err))
	defer cl.Close()

	tor, err := cl.AddTorrent(&mi)
	qt.Assert(t, qt.IsNil(err))
	tor.AddWebSeeds([]string{"http://example.invalid/a.bin"})

	qt.Check(t, qt.Equals(tor.Stats().ActiveWebSeeds, 0))

	tor.cl.lock()
	for _, ws := range tor.webSeeds {
		if ws.activeRequests == nil {
			ws.activeRequests = make(map[*webseedRequest]struct{})
		}
		ws.activeRequests[&webseedRequest{}] = struct{}{}
	}
	tor.cl.unlock()

	qt.Check(t, qt.Equals(tor.Stats().ActiveWebSeeds, 1))
	qt.Check(t, qt.Equals(cl.Stats().ActiveWebSeeds, 1))

	tor.cl.lock()
	for _, ws := range tor.webSeeds {
		clear(ws.activeRequests)
	}
	tor.cl.unlock()

	qt.Check(t, qt.Equals(tor.Stats().ActiveWebSeeds, 0))
}

func TestReleaseStorageCallbackCallingPriorityDoesNotDeadlockWithDrop(t *testing.T) {
	spec := testutil.Torrent{
		Name:  "dropdeadlock",
		Files: []testutil.File{{Name: "a.bin", Data: "aaaa"}},
	}
	mi, _ := spec.Generate(4)
	entered := make(chan struct{})
	unblock := make(chan struct{})
	var tor *Torrent
	st := &priorityCheckStorage{
		data: []byte("aaaa"),
		onRel: func(fileIndex int) {
			close(entered)
			<-unblock
			// Re-entering File.Priority() acquires client/domain read lock while storageLock.RLock is held.
			_ = tor.Files()[fileIndex].Priority()
		},
	}

	cfg := TestingConfig(t)
	cfg.DefaultStorage = st
	cl, err := NewClient(cfg)
	qt.Assert(t, qt.IsNil(err))
	defer cl.Close()

	tor, err = cl.AddTorrent(&mi)
	qt.Assert(t, qt.IsNil(err))

	relDone := make(chan error, 1)
	go func() {
		relDone <- tor.Files()[0].ReleaseStorage()
	}()
	<-entered

	dropDone := make(chan struct{})
	go func() {
		tor.Drop()
		close(dropDone)
	}()
	// Wait briefly so Drop reaches its storage-close wg.Wait().
	time.Sleep(25 * time.Millisecond)
	close(unblock)

	select {
	case err := <-relDone:
		qt.Assert(t, qt.IsNil(err))
	case <-time.After(3 * time.Second):
		t.Fatal("ReleaseStorage deadlocked with Torrent.Drop")
	}
	select {
	case <-dropDone:
	case <-time.After(3 * time.Second):
		t.Fatal("Torrent.Drop deadlocked with ReleaseStorage")
	}
}

func TestAcceptChunkRejectedDuringPieceHashingAndMarking(t *testing.T) {
	spec := testutil.Torrent{
		Name:  "rejectchunk",
		Files: []testutil.File{{Name: "a.bin", Data: "aaaa"}},
	}
	mi, _ := spec.Generate(4)
	cfg := TestingConfig(t)
	cl, err := NewClient(cfg)
	qt.Assert(t, qt.IsNil(err))
	defer cl.Close()

	tor, err := cl.AddTorrent(&mi)
	qt.Assert(t, qt.IsNil(err))
	cn := &PeerConn{cl: cl, t: tor}
	msg := &pp.Message{Type: pp.Piece, Index: 0, Begin: 0, Piece: []byte("aaaa")}

	tor.cl.lock()
	tor.pieces[0].check = pieceCheckHashing
	w1 := tor.acceptChunk(cn, msg, true)
	tor.pieces[0].check = pieceCheckMarking
	w2 := tor.acceptChunk(cn, msg, true)
	tor.pieces[0].check = pieceCheckIdle
	tor.cl.unlock()

	qt.Check(t, qt.IsNil(w1))
	qt.Check(t, qt.IsNil(w2))
}

func TestReleaseStorageSuppressesConcurrentPriorityAndRestoresOnError(t *testing.T) {
	spec := testutil.Torrent{
		Name:  "priosuppress",
		Files: []testutil.File{{Name: "a.bin", Data: "aaaa"}},
	}
	mi, _ := spec.Generate(4)
	var failRelease atomic.Bool
	entered := make(chan struct{})
	unblock := make(chan struct{})
	var tor *Torrent
	st := &priorityCheckStorage{
		data: []byte("aaaa"),
		onRel: func(fileIndex int) {
			if failRelease.Load() {
				return
			}
			close(entered)
			<-unblock
		},
	}

	cfg := TestingConfig(t)
	cfg.DefaultStorage = st
	cl, err := NewClient(cfg)
	qt.Assert(t, qt.IsNil(err))
	defer cl.Close()

	tor, err = cl.AddTorrent(&mi)
	qt.Assert(t, qt.IsNil(err))
	f := tor.Files()[0]
	f.SetPriority(PiecePriorityHigh)

	// 1. Concurrent SetPriority(High) during ReleaseStorage must remain suppressed while releasing
	// AND must not resurrect priority after ReleaseStorage succeeds (A-05).
	relDone := make(chan error, 1)
	go func() {
		relDone <- f.ReleaseStorage()
	}()
	<-entered
	f.SetPriority(PiecePriorityHigh)
	qt.Check(t, qt.Equals(tor.PieceState(0).Priority, PiecePriorityNone))
	close(unblock)
	qt.Assert(t, qt.IsNil(<-relDone))
	qt.Check(t, qt.Equals(f.Priority(), PiecePriorityNone))
	qt.Check(t, qt.Equals(tor.PieceState(0).Priority, PiecePriorityNone))

	// 2. If MarkFileReleased fails WITH a concurrent SetPriority(High), removing suppression
	// must immediately reconcile effective piece priority (A-05).
	failErr := io.ErrClosedPipe
	failEntered := make(chan struct{})
	failUnblock := make(chan struct{})
	st2 := &blockingFailingReleaseStorage{
		err:     failErr,
		entered: failEntered,
		unblock: failUnblock,
	}
	cfg2 := TestingConfig(t)
	cfg2.DefaultStorage = st2
	cl2, err := NewClient(cfg2)
	qt.Assert(t, qt.IsNil(err))
	defer cl2.Close()
	tor2, err := cl2.AddTorrent(&mi)
	qt.Assert(t, qt.IsNil(err))
	f2 := tor2.Files()[0]
	f2.SetPriority(PiecePriorityNormal)
	failDone := make(chan error, 1)
	go func() {
		failDone <- f2.ReleaseStorage()
	}()
	<-failEntered
	f2.SetPriority(PiecePriorityHigh)
	qt.Check(t, qt.Equals(tor2.PieceState(0).Priority, PiecePriorityNone))
	close(failUnblock)
	qt.Assert(t, qt.ErrorIs(<-failDone, failErr))
	qt.Check(t, qt.Equals(f2.Priority(), PiecePriorityHigh))
	qt.Check(t, qt.Equals(tor2.PieceState(0).Priority, PiecePriorityHigh))
}

type blockingFailingReleaseStorage struct {
	err     error
	entered chan struct{}
	unblock chan struct{}
}

func (s *blockingFailingReleaseStorage) OpenTorrent(_ context.Context, _ *metainfo.Info, _ metainfo.Hash) (storage.TorrentImpl, error) {
	return storage.TorrentImpl{
		Piece: func(p metainfo.Piece) storage.PieceImpl {
			return &priorityCheckPiece{s: &priorityCheckStorage{data: make([]byte, p.Offset()+p.Length()), released: true}, p: p}
		},
		MarkFileReleased: func(int) error {
			if s.entered != nil {
				close(s.entered)
			}
			if s.unblock != nil {
				<-s.unblock
			}
			return s.err
		},
	}, nil
}

func TestReleaseAndDiscardRacingWithDropSharedCappedStorage(t *testing.T) {
	capFunc := func() (int64, bool) { return 64 << 10, true }
	var capPtr storage.TorrentCapacity = &capFunc

	mkStorage := func() storage.ClientImpl {
		return &cappedCheckStorage{capPtr: capPtr}
	}

	spec1 := testutil.Torrent{Name: "t1", Files: []testutil.File{{Name: "a.bin", Data: "aaaa"}}}
	spec2 := testutil.Torrent{Name: "t2", Files: []testutil.File{{Name: "b.bin", Data: "bbbb"}}}
	mi1, _ := spec1.Generate(4)
	mi2, _ := spec2.Generate(4)

	cfg := TestingConfig(t)
	cfg.DefaultStorage = mkStorage()
	cl, err := NewClient(cfg)
	qt.Assert(t, qt.IsNil(err))
	defer cl.Close()

	tor1, err := cl.AddTorrent(&mi1)
	qt.Assert(t, qt.IsNil(err))
	tor2, err := cl.AddTorrent(&mi2)
	qt.Assert(t, qt.IsNil(err))
	defer tor2.Drop()

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		_ = tor1.Files()[0].ReleaseStorage()
		_ = tor1.Files()[0].DiscardStorage()
	}()
	go func() {
		defer wg.Done()
		tor1.Drop()
	}()
	wg.Wait()
}

type cappedCheckStorage struct {
	capPtr     storage.TorrentCapacity
	incomplete bool
}

func (s *cappedCheckStorage) OpenTorrent(_ context.Context, info *metainfo.Info, _ metainfo.Hash) (storage.TorrentImpl, error) {
	var closed atomic.Bool
	base := &priorityCheckStorage{data: make([]byte, info.TotalLength()), released: s.incomplete}
	return storage.TorrentImpl{
		Capacity: s.capPtr,
		Piece: func(p metainfo.Piece) storage.PieceImpl {
			return &closedGuardedPiece{closed: &closed, inner: &priorityCheckPiece{s: base, p: p}}
		},
		MarkFileReleased:  func(int) error { return nil },
		MarkFileDiscarded: func(int) error { return nil },
		Close: func() error {
			closed.Store(true)
			return nil
		},
	}, nil
}

type closedGuardedPiece struct {
	closed *atomic.Bool
	inner  storage.PieceImpl
}

func (p *closedGuardedPiece) ReadAt(b []byte, off int64) (int, error) { return p.inner.ReadAt(b, off) }
func (p *closedGuardedPiece) WriteAt(b []byte, off int64) (int, error) {
	return p.inner.WriteAt(b, off)
}
func (p *closedGuardedPiece) MarkComplete() error    { return p.inner.MarkComplete() }
func (p *closedGuardedPiece) MarkNotComplete() error { return p.inner.MarkNotComplete() }
func (p *closedGuardedPiece) Completion() storage.Completion {
	if p.closed.Load() {
		panic("Completion called on closed storage")
	}
	return p.inner.Completion()
}

func TestV2DuplicatePiecesRootReconcilesPendingOnKnownIncompleteStorage(t *testing.T) {
	const pieceLen = 16 << 10
	data := make([]byte, 2*pieceLen)
	for i := range data {
		data[i] = byte((i + 13) % 251)
	}
	h0 := sha256.Sum256(data[:pieceLen])
	h1 := sha256.Sum256(data[pieceLen:])
	pieceHashes := [][32]byte{h0, h1}
	piecesRoot := infohash_v2.T(merkle.RootWithPadHash(pieceHashes, metainfo.HashForPiecePad(pieceLen)))

	info := &metainfo.Info{
		Name:        "v2pending",
		PieceLength: pieceLen,
		MetaVersion: 2,
		FileTree: metainfo.FileTree{
			Dir: map[string]metainfo.FileTree{
				"dup1.bin": {File: metainfo.FileTreeFile{Length: int64(len(data)), PiecesRoot: string(piecesRoot[:])}},
				"dup2.bin": {File: metainfo.FileTreeFile{Length: int64(len(data)), PiecesRoot: string(piecesRoot[:])}},
			},
		},
	}
	infoBytes, err := bencode.Marshal(info)
	qt.Assert(t, qt.IsNil(err))
	mi := &metainfo.MetaInfo{InfoBytes: infoBytes}

	cfg := TestingConfig(t)
	cfg.DefaultStorage = storage.NewFileOpts(storage.NewFileClientOpts{
		ClientBaseDir:   t.TempDir(),
		PieceCompletion: storage.NewMapPieceCompletion(),
		UsePartFiles:    g.Some(false),
		DisableMmap:     true,
		KeepFileModes:   true,
	})
	cl, err := NewClient(cfg)
	qt.Assert(t, qt.IsNil(err))
	defer cl.Close()

	tor, err := cl.AddTorrent(mi)
	qt.Assert(t, qt.IsNil(err))
	<-tor.GotInfo()
	// Only want file 1 (dup2.bin); file 0 (dup1.bin) stays PiecePriorityNone.
	tor.Files()[1].Download()

	msg := pp.Message{Type: pp.Hashes, PiecesRoot: piecesRoot, Length: 2, Hashes: pieceHashes}
	cn := &PeerConn{wireState: new(peerWire.NewState()), cl: cl, t: tor}
	cn.wireState.SentHashRequest(peerWire.HashRequestFromMessage(&msg))

	tor.cl.lock()
	err = cn.onReadHashes(&msg)
	tor.checkPendingPiecesMatchesRequestOrder()
	file0Pending := tor._pendingPieces.Contains(tor.Files()[0].BeginPieceIndex())
	file1Pending := tor._pendingPieces.Contains(tor.Files()[1].BeginPieceIndex())
	tor.cl.unlock()

	qt.Assert(t, qt.IsNil(err))
	qt.Check(t, qt.IsFalse(file0Pending))
	qt.Check(t, qt.IsTrue(file1Pending))
}

func TestDeferStorageOpenConcurrentStorageStateNoRace(t *testing.T) {
	spec := testutil.Torrent{
		Name:  "deferopen",
		Files: []testutil.File{{Name: "a.bin", Data: "aaaa"}},
	}
	mi, _ := spec.Generate(4)
	cfg := TestingConfig(t)
	cl, err := NewClient(cfg)
	qt.Assert(t, qt.IsNil(err))
	defer cl.Close()

	tor, _, err := cl.AddTorrentSpec(&TorrentSpec{
		AddTorrentOpts: AddTorrentOpts{
			InfoHash:         mi.HashInfoBytes(),
			InfoBytes:        mi.InfoBytes,
			DeferStorageOpen: true,
		},
	})
	qt.Assert(t, qt.IsNil(err))
	<-tor.GotInfo()

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		st := storage.NewFileOpts(storage.NewFileClientOpts{
			ClientBaseDir:   t.TempDir(),
			PieceCompletion: storage.NewMapPieceCompletion(),
			UsePartFiles:    g.Some(false),
			DisableMmap:     true,
		})
		defer st.Close()
		_ = tor.OpenStorage(context.Background(), st)
	}()
	go func() {
		defer wg.Done()
		for range 50 {
			_, _ = tor.Files()[0].StorageState()
			_ = tor.Files()[0].CloseWriter()
		}
	}()
	wg.Wait()
}

// NEW-01: Reentrant File.StorageState()/File.Released() inside MarkFileReleased
// while Torrent.Drop() is waiting to close storage must not deadlock.
func TestReleaseStorageReentrantStorageStateDoesNotDeadlockWithDrop(t *testing.T) {
	spec := testutil.Torrent{Name: "reentrant", Files: []testutil.File{{Name: "a.bin", Data: "aaaa"}}}
	mi, _ := spec.Generate(4)

	entered := make(chan struct{})
	dropStarted := make(chan struct{})
	var f *File
	st := &priorityCheckStorage{
		data: []byte("aaaa"),
		onRel: func(int) {
			close(entered)
			<-dropStarted
			// Give Drop() a moment to set storageClosing and wait on storageOps.
			time.Sleep(15 * time.Millisecond)
			_, _ = f.StorageState()
			_ = f.Released()
		},
	}

	cfg := TestingConfig(t)
	cfg.DefaultStorage = st
	cl, err := NewClient(cfg)
	qt.Assert(t, qt.IsNil(err))
	defer cl.Close()

	tor, err := cl.AddTorrent(&mi)
	qt.Assert(t, qt.IsNil(err))
	f = tor.Files()[0]

	relDone := make(chan error, 1)
	go func() {
		relDone <- f.ReleaseStorage()
	}()
	<-entered

	dropDone := make(chan struct{})
	go func() {
		close(dropStarted)
		tor.Drop()
		close(dropDone)
	}()

	select {
	case <-dropDone:
	case <-time.After(3 * time.Second):
		t.Fatal("deadlock between reentrant StorageState and Drop")
	}
	select {
	case <-relDone:
	case <-time.After(3 * time.Second):
		t.Fatal("ReleaseStorage did not return")
	}
}

// NEW-02: Drop() must hold a per-infohash closing reservation until old storage
// Close() finishes so AddTorrent cannot reopen the same paths concurrently.
func TestDropClosingReservationBlocksReopenUntilStorageDrains(t *testing.T) {
	spec := testutil.Torrent{Name: "reopen", Files: []testutil.File{{Name: "a.bin", Data: "aaaa"}}}
	mi, _ := spec.Generate(4)

	closeStarted := make(chan struct{})
	allowClose := make(chan struct{})
	var closeFinished atomic.Bool
	var openCount atomic.Int32
	var reopenedEarly atomic.Bool

	st := &closeBarrierStorage{
		onOpen: func() {
			if openCount.Add(1) == 2 && !closeFinished.Load() {
				reopenedEarly.Store(true)
			}
		},
		onClose: func() {
			if openCount.Load() == 1 {
				close(closeStarted)
				<-allowClose
				closeFinished.Store(true)
			}
		},
	}

	cfg := TestingConfig(t)
	cfg.DefaultStorage = st
	cl, err := NewClient(cfg)
	qt.Assert(t, qt.IsNil(err))
	defer cl.Close()

	tor1, err := cl.AddTorrent(&mi)
	qt.Assert(t, qt.IsNil(err))

	dropDone := make(chan struct{})
	go func() {
		tor1.Drop()
		close(dropDone)
	}()
	<-closeStarted

	addDone := make(chan *Torrent, 1)
	go func() {
		tor2, err := cl.AddTorrent(&mi)
		qt.Assert(t, qt.IsNil(err))
		addDone <- tor2
	}()

	// AddTorrent must remain blocked while old storage Close() is still running.
	select {
	case <-addDone:
		t.Fatal("AddTorrent reopened torrent before old storage finished closing")
	case <-time.After(50 * time.Millisecond):
	}

	close(allowClose)
	<-dropDone
	tor2 := <-addDone
	defer tor2.Drop()
	qt.Check(t, qt.IsFalse(reopenedEarly.Load()))
}

type closeBarrierStorage struct {
	onOpen  func()
	onClose func()
}

func (s *closeBarrierStorage) OpenTorrent(_ context.Context, info *metainfo.Info, _ metainfo.Hash) (storage.TorrentImpl, error) {
	if s.onOpen != nil {
		s.onOpen()
	}
	base := &priorityCheckStorage{data: make([]byte, info.TotalLength())}
	return storage.TorrentImpl{
		Piece: func(p metainfo.Piece) storage.PieceImpl {
			return &priorityCheckPiece{s: base, p: p}
		},
		Close: func() error {
			if s.onClose != nil {
				s.onClose()
			}
			return nil
		},
	}, nil
}

// NEW-03: Capped storage reporting Complete while ReadAt always returns EOF must
// stop immediately when ctx is cancelled instead of recursing forever.
func TestCappedStorageReaderCancelsWithoutRecursionHang(t *testing.T) {
	spec := testutil.Torrent{Name: "cappedread", Files: []testutil.File{{Name: "a.bin", Data: "aaaa"}}}
	mi, _ := spec.Generate(4)

	capFunc := func() (int64, bool) { return 64 << 10, true }
	var capPtr storage.TorrentCapacity = &capFunc

	cfg := TestingConfig(t)
	cfg.DefaultStorage = &alwaysEOFCappedStorage{capPtr: capPtr}
	cl, err := NewClient(cfg)
	qt.Assert(t, qt.IsNil(err))
	defer cl.Close()

	tor, err := cl.AddTorrent(&mi)
	qt.Assert(t, qt.IsNil(err))
	r := tor.Files()[0].NewReader()
	defer r.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	var buf [4]byte
	_, err = r.ReadContext(ctx, buf[:])
	qt.Assert(t, qt.ErrorIs(err, context.DeadlineExceeded))
}

type alwaysEOFCappedStorage struct {
	capPtr storage.TorrentCapacity
}

func (s *alwaysEOFCappedStorage) OpenTorrent(_ context.Context, _ *metainfo.Info, _ metainfo.Hash) (storage.TorrentImpl, error) {
	return storage.TorrentImpl{
		Capacity: s.capPtr,
		Piece: func(metainfo.Piece) storage.PieceImpl {
			return alwaysEOFPiece{}
		},
	}, nil
}

type alwaysEOFPiece struct{}

func (alwaysEOFPiece) ReadAt([]byte, int64) (int, error)  { return 0, io.EOF }
func (alwaysEOFPiece) WriteAt([]byte, int64) (int, error) { return 0, io.ErrClosedPipe }
func (alwaysEOFPiece) MarkComplete() error                { return nil }
func (alwaysEOFPiece) MarkNotComplete() error             { return nil }
func (alwaysEOFPiece) Completion() storage.Completion {
	return storage.Completion{Ok: true, Complete: true}
}

// Second pure-v2 torrent with piece layers on a shared capped storage group must
// not panic in PieceRequestOrder.Update during setInfoBytesLocked (A-11/signoff).
func TestSecondPureV2TorrentOnSharedCappedStorageWithPieceLayers(t *testing.T) {
	const pieceLen = 16 << 10
	capFunc := func() (int64, bool) { return 256 << 10, true }
	var capPtr storage.TorrentCapacity = &capFunc

	mkV2 := func(name string, seed byte) (*metainfo.MetaInfo, map[string]string) {
		data := make([]byte, 2*pieceLen)
		for i := range data {
			data[i] = byte((i + int(seed)) % 251)
		}
		h0 := sha256.Sum256(data[:pieceLen])
		h1 := sha256.Sum256(data[pieceLen:])
		pieceHashes := [][32]byte{h0, h1}
		piecesRoot := infohash_v2.T(merkle.RootWithPadHash(pieceHashes, metainfo.HashForPiecePad(pieceLen)))
		info := &metainfo.Info{
			Name:        name,
			PieceLength: pieceLen,
			MetaVersion: 2,
			FileTree: metainfo.FileTree{
				Dir: map[string]metainfo.FileTree{
					"f.bin": {File: metainfo.FileTreeFile{Length: int64(len(data)), PiecesRoot: string(piecesRoot[:])}},
				},
			},
		}
		b, err := bencode.Marshal(info)
		qt.Assert(t, qt.IsNil(err))
		layer := make([]byte, 0, 64)
		layer = append(layer, h0[:]...)
		layer = append(layer, h1[:]...)
		return &metainfo.MetaInfo{InfoBytes: b}, map[string]string{string(piecesRoot[:]): string(layer)}
	}

	cfg := TestingConfig(t)
	cfg.DefaultStorage = &cappedCheckStorage{capPtr: capPtr, incomplete: true}
	cl, err := NewClient(cfg)
	qt.Assert(t, qt.IsNil(err))
	defer cl.Close()

	mi1, layers1 := mkV2("v2one", 1)
	spec1, err := TorrentSpecFromMetaInfoErr(mi1)
	qt.Assert(t, qt.IsNil(err))
	spec1.PieceLayers = layers1
	tor1, _, err := cl.AddTorrentSpec(spec1)
	qt.Assert(t, qt.IsNil(err))
	defer tor1.Drop()

	mi2, layers2 := mkV2("v2two", 2)
	spec2, err := TorrentSpecFromMetaInfoErr(mi2)
	qt.Assert(t, qt.IsNil(err))
	spec2.PieceLayers = layers2
	tor2, _, err := cl.AddTorrentSpec(spec2)
	qt.Assert(t, qt.IsNil(err))
	defer tor2.Drop()
	<-tor2.GotInfo()
}

// Blocked AddTorrentSpec waiting on closingTorrents must NOT resurrect a closed Client.
func TestBlockedAddDoesNotResurrectClosedClient(t *testing.T) {
	spec := testutil.Torrent{Name: "resurrect", Files: []testutil.File{{Name: "a.bin", Data: "aaaa"}}}
	mi, _ := spec.Generate(4)

	closeStarted := make(chan struct{})
	allowClose := make(chan struct{})
	st := &closeBarrierStorage{
		onClose: func() {
			close(closeStarted)
			<-allowClose
		},
	}
	cfg := TestingConfig(t)
	cfg.DefaultStorage = st
	cl, err := NewClient(cfg)
	qt.Assert(t, qt.IsNil(err))

	tor1, err := cl.AddTorrent(&mi)
	qt.Assert(t, qt.IsNil(err))

	dropDone := make(chan struct{})
	go func() {
		tor1.Drop()
		close(dropDone)
	}()
	<-closeStarted

	addErrCh := make(chan error, 1)
	go func() {
		_, err := cl.AddTorrent(&mi)
		addErrCh <- err
	}()
	time.Sleep(25 * time.Millisecond)

	clCloseDone := make(chan struct{})
	go func() {
		cl.Close()
		close(clCloseDone)
	}()
	time.Sleep(25 * time.Millisecond)
	close(allowClose)
	<-dropDone
	<-clCloseDone

	err = <-addErrCh
	qt.Assert(t, qt.IsNotNil(err))
}

// Drop during deferred OpenStorage must reserve closingTorrents and close
// abandoned storage outside cl.lock() without deadlocking reentrant callbacks.
func TestDropDuringDeferredOpenStorageClosesOutsideLockAndReserves(t *testing.T) {
	spec := testutil.Torrent{Name: "defdrop", Files: []testutil.File{{Name: "a.bin", Data: "aaaa"}}}
	mi, _ := spec.Generate(4)

	openEntered := make(chan struct{})
	allowOpenReturn := make(chan struct{})
	abandonedClosed := make(chan struct{})
	var tor *Torrent

	cfg := TestingConfig(t)
	cl, err := NewClient(cfg)
	qt.Assert(t, qt.IsNil(err))
	defer cl.Close()

	tor, _, err = cl.AddTorrentSpec(&TorrentSpec{
		AddTorrentOpts: AddTorrentOpts{
			InfoHash:         mi.HashInfoBytes(),
			InfoBytes:        mi.InfoBytes,
			DeferStorageOpen: true,
		},
	})
	qt.Assert(t, qt.IsNil(err))
	<-tor.GotInfo()

	st := &closeBarrierStorage{
		onOpen: func() {
			close(openEntered)
			<-allowOpenReturn
		},
		onClose: func() {
			// Re-enter client RLock via File.Priority(); deadlocks if called under cl.lock().
			_ = tor.Files()[0].Priority()
			close(abandonedClosed)
		},
	}

	openErrCh := make(chan error, 1)
	go func() {
		openErrCh <- tor.OpenStorage(context.Background(), st)
	}()
	<-openEntered

	dropDone := make(chan struct{})
	go func() {
		tor.Drop()
		close(dropDone)
	}()
	time.Sleep(25 * time.Millisecond)

	// Re-adding same infohash while deferred OpenStorage is still draining must block.
	readdDone := make(chan *Torrent, 1)
	go func() {
		t2, err := cl.AddTorrent(&mi)
		qt.Assert(t, qt.IsNil(err))
		readdDone <- t2
	}()
	select {
	case <-readdDone:
		t.Fatal("re-add proceeded while deferred OpenStorage was still draining")
	case <-time.After(30 * time.Millisecond):
	}

	close(allowOpenReturn)
	select {
	case <-abandonedClosed:
	case <-time.After(3 * time.Second):
		t.Fatal("deadlock closing abandoned deferred storage")
	}
	qt.Assert(t, qt.ErrorIs(<-openErrCh, errTorrentClosed))
	<-dropDone
	t2 := <-readdDone
	t2.Drop()
}

// P1 #5: Chunk write failing with errTorrentClosed after Drop() on shared capped
// storage must return cleanly from finishChunkWrite without panicking on deleted
// PieceRequestOrder keys.
func TestFinishChunkWriteAfterDropOnSharedCappedStorageNoPanic(t *testing.T) {
	capFunc := func() (int64, bool) { return 64 << 10, true }
	var capPtr storage.TorrentCapacity = &capFunc

	spec1 := testutil.Torrent{Name: "fcw1", Files: []testutil.File{{Name: "a.bin", Data: "aaaa"}}}
	spec2 := testutil.Torrent{Name: "fcw2", Files: []testutil.File{{Name: "b.bin", Data: "bbbb"}}}
	mi1, _ := spec1.Generate(4)
	mi2, _ := spec2.Generate(4)

	cfg := TestingConfig(t)
	cfg.DefaultStorage = &cappedCheckStorage{capPtr: capPtr, incomplete: true}
	cl, err := NewClient(cfg)
	qt.Assert(t, qt.IsNil(err))
	defer cl.Close()

	tor1, err := cl.AddTorrent(&mi1)
	qt.Assert(t, qt.IsNil(err))
	tor2, err := cl.AddTorrent(&mi2)
	qt.Assert(t, qt.IsNil(err))
	defer tor2.Drop()

	cn := &PeerConn{wireState: new(peerWire.NewState()), cl: cl, t: tor1}
	msg := &pp.Message{Type: pp.Piece, Index: 0, Begin: 0, Piece: []byte("aaaa")}

	tor1.cl.lock()
	w := tor1.acceptChunk(cn, msg, true)
	tor1.cl.unlock()
	qt.Assert(t, qt.IsNotNil(w))

	// Drop tor1 while chunk write is in flight; shared capped order stays alive via tor2.
	tor1.Drop()
	qt.Check(t, qt.IsFalse(tor1.pieceRequestOrderInitialized))

	// writeChunk rejects with errTorrentClosed, and finishChunkWrite must not panic.
	writeErr := tor1.writeChunk(w.index, w.begin, w.data)
	qt.Assert(t, qt.ErrorIs(writeErr, errTorrentClosed))
	tor1.cl.lock()
	tor1.finishChunkWrite(w, writeErr)
	tor1.cl.unlock()
}

// A-10: Budget-releasing wakeups on torrent A must propagate to low-request peers
// on sibling torrent B sharing the same capped storage group.
func TestSharedBudgetWakeupNotifiesSiblingTorrentPeer(t *testing.T) {
	capFunc := func() (int64, bool) { return 64 << 10, true }
	var capPtr storage.TorrentCapacity = &capFunc

	spec1 := testutil.Torrent{Name: "sb1", Files: []testutil.File{{Name: "a.bin", Data: "aaaa"}}}
	spec2 := testutil.Torrent{Name: "sb2", Files: []testutil.File{{Name: "b.bin", Data: "bbbb"}}}
	mi1, _ := spec1.Generate(4)
	mi2, _ := spec2.Generate(4)

	cfg := TestingConfig(t)
	cfg.DefaultStorage = &cappedCheckStorage{capPtr: capPtr, incomplete: true}
	cl, err := NewClient(cfg)
	qt.Assert(t, qt.IsNil(err))
	defer cl.Close()

	tor1, err := cl.AddTorrent(&mi1)
	qt.Assert(t, qt.IsNil(err))
	defer tor1.Drop()
	tor2, err := cl.AddTorrent(&mi2)
	qt.Assert(t, qt.IsNil(err))
	defer tor2.Drop()

	tor1.AddWebSeeds([]string{"http://example.invalid/"})
	tor1.Files()[0].SetPriority(PiecePriorityHigh)

	peerB := &PeerConn{
		wireState: new(peerWire.NewState()),
		cl:        cl,
		t:         tor2,
	}
	tor2.cl.lock()
	tor2.conns[peerB] = struct{}{}
	peerB.needRequestUpdate = ""
	tor1.updateRequestsOfSharedBudgetLowOnRequests("shared budget freed")
	gotReason := peerB.needRequestUpdate

	// WebSeed availability loss (removeFilePieces & close) must also wake sibling peerB.
	var ws *WebSeed
	for _, s := range tor1.webSeeds {
		ws = s
		break
	}
	qt.Assert(t, qt.IsNotNil(ws))
	qt.Assert(t, qt.IsTrue(ws.client.Pieces.Contains(0)))

	peerB.needRequestUpdate = ""
	ws.removeFilePieces(0)
	gotRemoveReason := peerB.needRequestUpdate

	peerB.needRequestUpdate = ""
	ws.close()
	gotWSCloseReason := peerB.needRequestUpdate
	tor2.cl.unlock()

	// Dropping tor1 must wake sibling peerB on tor2.
	tor2.cl.lock()
	peerB.needRequestUpdate = ""
	tor2.cl.unlock()
	tor1.Drop()
	tor2.cl.lock()
	gotDropReason := peerB.needRequestUpdate
	delete(tor2.conns, peerB)
	tor2.cl.unlock()

	qt.Check(t, qt.Equals(gotReason, updateRequestReason("shared budget freed")))
	qt.Check(t, qt.Equals(gotRemoveReason, updateRequestReason("file unavailable on webseed")))
	qt.Check(t, qt.Equals(gotWSCloseReason, updateRequestReason("WebSeed.onClose")))
	qt.Check(t, qt.Equals(gotDropReason, updateRequestReason("Torrent.close")))
}

func TestPeerTCPDialContextUsedForOutgoingPeerConns(t *testing.T) {
	var tcpDialCalls atomic.Int32
	var udpListenCalls atomic.Int32

	srv, err := net.Listen("tcp4", "127.0.0.1:0")
	qt.Assert(t, qt.IsNil(err))
	defer srv.Close()
	go func() {
		for {
			c, err := srv.Accept()
			if err != nil {
				return
			}
			_ = c.Close()
		}
	}()

	cfg := TestingConfig(t)
	cfg.DisableUTP = false
	cfg.DisableTCP = false
	cfg.DisableIPv6 = true
	cfg.PeerTCPDialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		tcpDialCalls.Add(1)
		return (&net.Dialer{}).DialContext(ctx, network, addr)
	}
	cfg.ListenPacket = func(network, addr string) (net.PacketConn, error) {
		udpListenCalls.Add(1)
		return net.ListenPacket(network, addr)
	}

	cl, err := NewClient(cfg)
	qt.Assert(t, qt.IsNil(err))
	defer cl.Close()

	qt.Assert(t, qt.IsTrue(udpListenCalls.Load() >= 1))

	var foundTCP bool
	for _, d := range cl.dialers {
		if d.DialerNetwork() == "tcp4" || d.DialerNetwork() == "tcp" {
			foundTCP = true
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			conn, dialErr := d.Dial(ctx, srv.Addr().String())
			cancel()
			qt.Assert(t, qt.IsNil(dialErr))
			_ = conn.Close()
			break
		}
	}
	qt.Assert(t, qt.IsTrue(foundTCP))
	qt.Assert(t, qt.Equals(tcpDialCalls.Load(), int32(1)))
}
