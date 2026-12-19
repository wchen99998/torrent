package storage

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	g "github.com/anacrolix/generics"
	"github.com/go-quicktest/qt"

	"github.com/anacrolix/torrent/metainfo"
)

func testTwoFileInfo() (*metainfo.Info, metainfo.Hash) {
	// PieceLength = 8.
	// File 0: length 10 -> piece 0 (bytes 0..7), piece 1 (bytes 8..9) [boundary with file 1!]
	// File 1: length 6  -> piece 1 (bytes 0..5)
	info := &metainfo.Info{
		Name:        "bundle",
		PieceLength: 8,
		Files: []metainfo.FileInfo{
			{Path: []string{"a.bin"}, Length: 10},
			{Path: []string{"b.bin"}, Length: 6},
		},
		Pieces: make([]byte, 2*metainfo.HashSize),
	}
	return info, metainfo.Hash{1, 2, 3}
}

func TestPlanFilesAndFilePathMakerErr(t *testing.T) {
	baseDir := t.TempDir()
	info, ih := testTwoFileInfo()

	plan, err := PlanFiles(NewFileClientOpts{
		ClientBaseDir:   baseDir,
		TorrentDirMaker: InfoHashPathMaker,
		FilePathMakerErr: func(opts FilePathMakerOpts) (string, error) {
			if opts.FileIndex == 0 {
				return filepath.Join("custom", "first.bin"), nil
			}
			return opts.DefaultPath, nil
		},
	}, info, ih)
	qt.Assert(t, qt.IsNil(err))
	qt.Assert(t, qt.HasLen(plan.Files, 2))
	qt.Assert(t, qt.Equals(plan.TorrentDir, filepath.Join(baseDir, ih.HexString())))
	qt.Assert(t, qt.Equals(plan.Files[0].StoragePath, filepath.Join(plan.TorrentDir, "custom", "first.bin")))
	qt.Assert(t, qt.Equals(plan.Files[1].StoragePath, filepath.Join(plan.TorrentDir, "bundle", "b.bin")))

	// Path escape must fail.
	_, err = PlanFiles(NewFileClientOpts{
		ClientBaseDir: baseDir,
		FilePathMakerErr: func(opts FilePathMakerOpts) (string, error) {
			return filepath.Join("..", "escape.bin"), nil
		},
	}, info, ih)
	qt.Assert(t, qt.IsNotNil(err))

	// Maker error propagates.
	wantErr := errors.New("boom")
	_, err = PlanFiles(NewFileClientOpts{
		ClientBaseDir: baseDir,
		FilePathMakerErr: func(opts FilePathMakerOpts) (string, error) {
			return "", wantErr
		},
	}, info, ih)
	qt.Assert(t, qt.ErrorIs(err, wantErr))
}

func TestFileReleaseClosesCachedWriterPreservesHardlinkAndBoundary(t *testing.T) {
	baseDir := t.TempDir()
	info, ih := testTwoFileInfo()

	cl := NewFileOpts(NewFileClientOpts{
		ClientBaseDir:   baseDir,
		PieceCompletion: NewMapPieceCompletion(),
		UsePartFiles:    g.Some(false),
		DisableMmap:     true,
		KeepFileModes:   true,
	})
	defer cl.Close()

	torImpl, err := cl.OpenTorrent(context.Background(), info, ih)
	qt.Assert(t, qt.IsNil(err))
	defer torImpl.Close()

	tor := &Torrent{torImpl}
	fileA := filepath.Join(baseDir, "bundle", "a.bin")
	fileB := filepath.Join(baseDir, "bundle", "b.bin")

	// Write piece 0 (bytes 0..7 of file A) and piece 1 (bytes 8..9 of file A + bytes 0..5 of file B).
	p0Data := []byte("01234567")
	p1Data := []byte("89ABCDEF")
	p0 := tor.Piece(info.Piece(0))
	p1 := tor.Piece(info.Piece(1))
	n, err := p0.WriteAt(p0Data, 0)
	qt.Assert(t, qt.IsNil(err))
	qt.Assert(t, qt.Equals(n, len(p0Data)))
	qt.Assert(t, qt.IsNil(p0.MarkComplete()))
	n, err = p1.WriteAt(p1Data, 0)
	qt.Assert(t, qt.IsNil(err))
	qt.Assert(t, qt.Equals(n, len(p1Data)))
	qt.Assert(t, qt.IsNil(p1.MarkComplete()))

	// Verify classicFileIo cached a writer for fileA, and CloseFileWriter closes it cleanly.
	fci := torImpl.Piece(info.Piece(0)).(*filePieceImpl).t.io.(*classicFileIo)
	fci.mu.Lock()
	_, hadCachedA := fci.writers[fileA]
	fci.mu.Unlock()
	qt.Assert(t, qt.IsTrue(hadCachedA))

	qt.Assert(t, qt.IsNil(tor.CloseFileWriter(0)))
	fci.mu.Lock()
	_, stillCachedA := fci.writers[fileA]
	fci.mu.Unlock()
	qt.Assert(t, qt.IsFalse(stillCachedA))

	// Re-open writer for fileA to also prove MarkFileReleased itself closes cached writers.
	_, err = p0.WriteAt(p0Data, 0)
	qt.Assert(t, qt.IsNil(err))
	fci.mu.Lock()
	_, cachedBeforeRelease := fci.writers[fileA]
	fci.mu.Unlock()
	qt.Assert(t, qt.IsTrue(cachedBeforeRelease))

	// Hardlink file A to staging BEFORE MarkFileReleased (zero-copy staging flow).
	stagingA := filepath.Join(baseDir, "staged-a.bin")
	qt.Assert(t, qt.IsNil(os.Link(fileA, stagingA)))

	// Release file A.
	qt.Assert(t, qt.IsNil(tor.MarkFileReleased(0)))

	// Writer cache for fileA must be empty and original fileA must be removed.
	fci.mu.Lock()
	_, cachedAfterRelease := fci.writers[fileA]
	fci.mu.Unlock()
	qt.Assert(t, qt.IsFalse(cachedAfterRelease))
	_, err = os.Stat(fileA)
	qt.Assert(t, qt.IsTrue(errors.Is(err, os.ErrNotExist)))

	state, err := tor.FileState(0)
	qt.Assert(t, qt.IsNil(err))
	qt.Assert(t, qt.IsTrue(state.Released))

	// Reading boundary piece 1 must still return full verified bytes ("89ABCDEF") via WriteTo and ReadAt.
	var buf bytes.Buffer
	written, err := p1.WriteTo(&buf)
	qt.Assert(t, qt.IsNil(err))
	qt.Assert(t, qt.Equals(written, int64(len(p1Data))))
	qt.Assert(t, qt.Equals(buf.String(), string(p1Data)))

	readBuf := make([]byte, len(p1Data))
	rn, err := p1.ReadAt(readBuf, 0)
	qt.Assert(t, qt.IsNil(err))
	qt.Assert(t, qt.Equals(rn, len(p1Data)))
	qt.Assert(t, qt.Equals(string(readBuf), string(p1Data)))

	// Writing to boundary piece 1 later (e.g. if file B is re-downloaded) must write to
	// the released boundary fragment, NEVER mutating the hardlinked staging inode!
	_, err = p1.WriteAt([]byte("XXabcdef"), 0)
	qt.Assert(t, qt.IsNil(err))
	stagedBytes, err := os.ReadFile(stagingA)
	qt.Assert(t, qt.IsNil(err))
	qt.Assert(t, qt.Equals(string(stagedBytes), "0123456789"))

	// Discard file B: removes file B, closes its cached writer, and marks piece 1 incomplete.
	qt.Assert(t, qt.IsNil(tor.MarkFileDiscarded(1)))
	fci.mu.Lock()
	_, cachedAfterDiscardB := fci.writers[fileB]
	fci.mu.Unlock()
	qt.Assert(t, qt.IsFalse(cachedAfterDiscardB))
	_, err = os.Stat(fileB)
	qt.Assert(t, qt.IsTrue(errors.Is(err, os.ErrNotExist)))
	qt.Assert(t, qt.IsFalse(p1.Completion().Complete))
}

func TestZeroLengthReleaseRefusesNonEmptyAndPreservesNeighborPieceCompletion(t *testing.T) {
	baseDir := t.TempDir()
	// PieceLength = 8. File 0 has 3 bytes (piece 0), File 1 is an unaligned 0-byte file at offset 3 (piece 0),
	// File 2 has 5 bytes (piece 0).
	info := &metainfo.Info{
		Name:        "bundle",
		PieceLength: 8,
		Files: []metainfo.FileInfo{
			{Path: []string{"a.bin"}, Length: 3},
			{Path: []string{"empty.bin"}, Length: 0},
			{Path: []string{"existing.bin"}, Length: 0},
			{Path: []string{"b.bin"}, Length: 5},
		},
		Pieces: make([]byte, metainfo.HashSize),
	}
	ih := metainfo.Hash{9, 8, 7}
	existingPath := filepath.Join(baseDir, "bundle", "existing.bin")
	qt.Assert(t, qt.IsNil(os.MkdirAll(filepath.Dir(existingPath), 0o755)))
	qt.Assert(t, qt.IsNil(os.WriteFile(existingPath, []byte("unrelated user data"), 0o644)))

	cl := NewFileOpts(NewFileClientOpts{
		ClientBaseDir:   baseDir,
		PieceCompletion: NewMapPieceCompletion(),
		UsePartFiles:    g.Some(false),
		DisableMmap:     true,
		KeepFileModes:   true,
	})
	defer cl.Close()
	torImpl, err := cl.OpenTorrent(context.Background(), info, ih)
	qt.Assert(t, qt.IsNil(err))
	defer torImpl.Close()
	tor := &Torrent{torImpl}

	// 1. Releasing or discarding a 0-byte entry that points to a pre-existing non-empty file must fail
	// and keep the pre-existing file untouched.
	qt.Assert(t, qt.IsNotNil(tor.MarkFileReleased(2)))
	qt.Assert(t, qt.IsNotNil(tor.MarkFileDiscarded(2)))
	got, err := os.ReadFile(existingPath)
	qt.Assert(t, qt.IsNil(err))
	qt.Assert(t, qt.Equals(string(got), "unrelated user data"))

	// 2. Releasing a genuine empty 0-byte file must NOT mark piece 0 complete (neighboring files are incomplete!).
	qt.Assert(t, qt.IsNil(tor.MarkFileReleased(1)))
	p0 := tor.Piece(info.Piece(0))
	qt.Assert(t, qt.IsFalse(p0.Completion().Complete))

	// 3. Completing piece 0 (which spans [a.bin(3), empty.bin(0), existing.bin(0), b.bin(5)]) must NOT
	// truncate the pre-existing non-empty file at existing.bin, nor flip piece 0 back to incomplete.
	n, err := p0.WriteAt([]byte("aaabbbbb"), 0)
	qt.Assert(t, qt.IsNil(err))
	qt.Assert(t, qt.Equals(n, 8))
	qt.Assert(t, qt.IsNil(p0.MarkComplete()))
	qt.Assert(t, qt.IsTrue(p0.Completion().Complete))
	got, err = os.ReadFile(existingPath)
	qt.Assert(t, qt.IsNil(err))
	qt.Assert(t, qt.Equals(string(got), "unrelated user data"))
}

func TestReleasedBoundaryPieceResumeWithFreshMapCompletion(t *testing.T) {
	baseDir := t.TempDir()
	info, ih := testTwoFileInfo()

	open := func() (ClientImplCloser, *Torrent) {
		cl := NewFileOpts(NewFileClientOpts{
			ClientBaseDir:   baseDir,
			PieceCompletion: NewMapPieceCompletion(),
			UsePartFiles:    g.Some(false),
			DisableMmap:     true,
			KeepFileModes:   true,
		})
		torImpl, err := cl.OpenTorrent(context.Background(), info, ih)
		qt.Assert(t, qt.IsNil(err))
		return cl, &Torrent{torImpl}
	}

	cl1, tor1 := open()
	p0 := tor1.Piece(info.Piece(0))
	p1 := tor1.Piece(info.Piece(1))
	_, err := p0.WriteAt([]byte("01234567"), 0)
	qt.Assert(t, qt.IsNil(err))
	qt.Assert(t, qt.IsNil(p0.MarkComplete()))
	_, err = p1.WriteAt([]byte("89ABCDEF"), 0)
	qt.Assert(t, qt.IsNil(err))
	qt.Assert(t, qt.IsNil(p1.MarkComplete()))
	// Release file 0 while file 1 remains intact on disk.
	qt.Assert(t, qt.IsNil(tor1.MarkFileReleased(0)))
	qt.Assert(t, qt.IsNil(tor1.Close()))
	qt.Assert(t, qt.IsNil(cl1.Close()))

	// Reopen with a brand-new ephemeral MapPieceCompletion (simulating process restart).
	cl2, tor2 := open()
	defer cl2.Close()
	defer tor2.Close()

	// Interior piece 0 (100% released) must immediately report complete.
	c0 := tor2.Piece(info.Piece(0)).Completion()
	qt.Check(t, qt.IsNil(c0.Err))
	qt.Check(t, qt.IsTrue(c0.Ok))
	qt.Check(t, qt.IsTrue(c0.Complete))

	// Boundary piece 1 (file 0 released fragment + file 1 intact on disk) must report
	// Ok=false (unknown) so the torrent verifier hashes and verifies it locally with 0 peers,
	// instead of wrongly reporting Ok=true, Complete=false from dataMissing().
	c1 := tor2.Piece(info.Piece(1)).Completion()
	qt.Check(t, qt.IsNil(c1.Err))
	qt.Check(t, qt.IsFalse(c1.Ok))

	// Confirm the full boundary piece can be read cleanly for hashing.
	var buf bytes.Buffer
	n, err := tor2.Piece(info.Piece(1)).WriteTo(&buf)
	qt.Assert(t, qt.IsNil(err))
	qt.Check(t, qt.Equals(n, int64(8)))
	qt.Check(t, qt.Equals(buf.String(), "89ABCDEF"))
}

func TestZeroLengthReleasedFileNotRecreatedOnReopen(t *testing.T) {
	baseDir := t.TempDir()
	info := &metainfo.Info{
		Name:        "bundle",
		PieceLength: 8,
		Files: []metainfo.FileInfo{
			{Path: []string{"empty.bin"}, Length: 0},
			{Path: []string{"data.bin"}, Length: 8},
		},
		Pieces: make([]byte, metainfo.HashSize),
	}
	ih := metainfo.Hash{4, 5, 6}
	emptyPath := filepath.Join(baseDir, "bundle", "empty.bin")

	open := func() (ClientImplCloser, *Torrent) {
		cl := NewFileOpts(NewFileClientOpts{
			ClientBaseDir:   baseDir,
			PieceCompletion: NewMapPieceCompletion(),
			UsePartFiles:    g.Some(false),
			DisableMmap:     true,
			KeepFileModes:   true,
		})
		torImpl, err := cl.OpenTorrent(context.Background(), info, ih)
		qt.Assert(t, qt.IsNil(err))
		return cl, &Torrent{torImpl}
	}

	cl1, tor1 := open()
	_, err := os.Stat(emptyPath)
	qt.Assert(t, qt.IsNil(err))
	qt.Assert(t, qt.IsNil(tor1.MarkFileReleased(0)))
	_, err = os.Stat(emptyPath)
	qt.Assert(t, qt.IsTrue(errors.Is(err, os.ErrNotExist)))
	qt.Assert(t, qt.IsNil(tor1.Close()))
	qt.Assert(t, qt.IsNil(cl1.Close()))

	// Reopening must load released markers before creating zero-length files so empty.bin stays absent.
	cl2, tor2 := open()
	defer cl2.Close()
	defer tor2.Close()
	_, err = os.Stat(emptyPath)
	qt.Check(t, qt.IsTrue(errors.Is(err, os.ErrNotExist)))
	st, err := tor2.FileState(0)
	qt.Assert(t, qt.IsNil(err))
	qt.Check(t, qt.IsTrue(st.Released))
}

func TestClassicFileIoConcurrentBorrowedReaderAndCloseWriter(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "concurrent.bin")
	ioImpl := newClassicFileIo().(*classicFileIo)
	defer ioImpl.Close()

	w, err := ioImpl.openForWrite(path, 16)
	qt.Assert(t, qt.IsNil(err))
	_, err = w.WriteAt([]byte("0123456789abcdef"), 0)
	qt.Assert(t, qt.IsNil(err))
	qt.Assert(t, qt.IsNil(w.Close()))

	// Borrow a reader while the cached writer is still open, then concurrently evict the writer.
	r, err := ioImpl.openForRead(path)
	qt.Assert(t, qt.IsNil(err))
	qt.Assert(t, qt.IsNil(ioImpl.closeWriter(path)))

	// The borrowed reader must remain valid until it explicitly closes (no fs.ErrClosed).
	var out bytes.Buffer
	n, err := r.writeToN(&out, 16)
	qt.Assert(t, qt.IsNil(err))
	qt.Check(t, qt.Equals(n, int64(16)))
	qt.Check(t, qt.Equals(out.String(), "0123456789abcdef"))
	qt.Assert(t, qt.IsNil(r.Close()))
}

func TestMarkFileReleasedRollbackPreservesPreexistingEndpointFiles(t *testing.T) {
	baseDir := t.TempDir()
	info, ih := testTwoFileInfo()
	// File 0 spans pieces 0..1; only piece 1 is a boundary piece.
	cl := NewFileOpts(NewFileClientOpts{
		ClientBaseDir:   baseDir,
		PieceCompletion: NewMapPieceCompletion(),
		UsePartFiles:    g.Some(false),
		DisableMmap:     true,
		KeepFileModes:   true,
	})
	defer cl.Close()
	torImpl, err := cl.OpenTorrent(context.Background(), info, ih)
	qt.Assert(t, qt.IsNil(err))
	defer torImpl.Close()
	tor := &Torrent{torImpl}

	fileA := filepath.Join(baseDir, "bundle", "a.bin")
	qt.Assert(t, qt.IsNil(os.MkdirAll(filepath.Dir(fileA), 0o755)))
	// Pre-existing unrelated file at non-boundary endpoint a.bin.released.0.
	preexistingEndpoint0 := fileA + ".released.0"
	qt.Assert(t, qt.IsNil(os.WriteFile(preexistingEndpoint0, []byte("precious-unrelated-data"), 0o644)))

	// Attempt to release file 0 when source a.bin is missing -> must fail and leave preexistingEndpoint0 intact.
	qt.Assert(t, qt.IsNotNil(tor.MarkFileReleased(0)))
	got, err := os.ReadFile(preexistingEndpoint0)
	qt.Assert(t, qt.IsNil(err))
	qt.Check(t, qt.Equals(string(got), "precious-unrelated-data"))

	// Now create a.bin, AND place a pre-existing unrelated file at a.bin.released (marker collision).
	// Writing boundary piece 1 succeeds, then marker creation must fail with EEXIST, roll back ONLY
	// the newly created a.bin.released.1, and preserve BOTH a.bin.released and preexistingEndpoint0!
	qt.Assert(t, qt.IsNil(os.WriteFile(fileA, []byte("0123456789"), 0o644)))
	preexistingMarker := fileA + ".released"
	qt.Assert(t, qt.IsNil(os.WriteFile(preexistingMarker, []byte("existing-marker-payload"), 0o644)))

	qt.Assert(t, qt.IsNotNil(tor.MarkFileReleased(0)))
	got, err = os.ReadFile(preexistingEndpoint0)
	qt.Assert(t, qt.IsNil(err))
	qt.Check(t, qt.Equals(string(got), "precious-unrelated-data"))
	gotMarker, err := os.ReadFile(preexistingMarker)
	qt.Assert(t, qt.IsNil(err))
	qt.Check(t, qt.Equals(string(gotMarker), "existing-marker-payload"))
	// The newly created boundary fragment a.bin.released.1 must have been rolled back.
	_, err = os.Stat(fileA + ".released.1")
	qt.Check(t, qt.IsTrue(errors.Is(err, os.ErrNotExist)))

	// Reopen: loadReleasedFileMarkers() must ignore the unowned a.bin.released marker
	// (neither deleting it nor treating file 0 as released) (A-01).
	qt.Assert(t, qt.IsNil(torImpl.Close()))
	qt.Assert(t, qt.IsNil(cl.Close()))

	cl2 := NewFileOpts(NewFileClientOpts{
		ClientBaseDir:   baseDir,
		PieceCompletion: NewMapPieceCompletion(),
		UsePartFiles:    g.Some(false),
		DisableMmap:     true,
		KeepFileModes:   true,
	})
	defer cl2.Close()
	torImpl2, err := cl2.OpenTorrent(context.Background(), info, ih)
	qt.Assert(t, qt.IsNil(err))
	defer torImpl2.Close()
	tor2 := &Torrent{torImpl2}

	st, err := tor2.FileState(0)
	qt.Assert(t, qt.IsNil(err))
	qt.Check(t, qt.IsFalse(st.Released))
	gotMarker, err = os.ReadFile(preexistingMarker)
	qt.Assert(t, qt.IsNil(err))
	qt.Check(t, qt.Equals(string(gotMarker), "existing-marker-payload"))

	// Discard must also preserve unowned marker and endpoint files (A-01).
	qt.Assert(t, qt.IsNil(tor2.MarkFileDiscarded(0)))
	gotMarker, err = os.ReadFile(preexistingMarker)
	qt.Assert(t, qt.IsNil(err))
	qt.Check(t, qt.Equals(string(gotMarker), "existing-marker-payload"))
	got, err = os.ReadFile(preexistingEndpoint0)
	qt.Assert(t, qt.IsNil(err))
	qt.Check(t, qt.Equals(string(got), "precious-unrelated-data"))
}

func TestUnownedReleasedMarkerIgnoredOnBoundarylessFile(t *testing.T) {
	baseDir := t.TempDir()
	info := &metainfo.Info{
		Name:        "solo",
		PieceLength: 8,
		Length:      8,
		Pieces:      make([]byte, 20),
	}
	ih := metainfo.HashBytes([]byte("solo-info"))
	// Pre-populate an unrelated solo.released marker with no payload file.
	markerPath := filepath.Join(baseDir, "solo.released")
	qt.Assert(t, qt.IsNil(os.WriteFile(markerPath, []byte("unrelated-marker"), 0o644)))

	cl := NewFileOpts(NewFileClientOpts{
		ClientBaseDir:   baseDir,
		PieceCompletion: NewMapPieceCompletion(),
		UsePartFiles:    g.Some(false),
		DisableMmap:     true,
	})
	defer cl.Close()
	torImpl, err := cl.OpenTorrent(context.Background(), info, ih)
	qt.Assert(t, qt.IsNil(err))
	defer torImpl.Close()
	tor := &Torrent{torImpl}

	st, err := tor.FileState(0)
	qt.Assert(t, qt.IsNil(err))
	qt.Check(t, qt.IsFalse(st.Released))
	// Must NOT report false completion for absent payload.
	c := tor.Piece(info.Piece(0)).Completion()
	qt.Check(t, qt.IsFalse(c.Complete))
	// Unrelated marker must still be intact.
	got, err := os.ReadFile(markerPath)
	qt.Assert(t, qt.IsNil(err))
	qt.Check(t, qt.Equals(string(got), "unrelated-marker"))
}

func TestRenameNoReplaceFallbackPreservesExisting(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "src.tmp")
	dst := filepath.Join(dir, "dst.bin")
	qt.Assert(t, qt.IsNil(os.WriteFile(src, []byte("new-data"), 0o644)))
	qt.Assert(t, qt.IsNil(os.WriteFile(dst, []byte("existing-data"), 0o644)))

	err := renameNoReplaceFallback(src, dst)
	qt.Assert(t, qt.IsTrue(errors.Is(err, os.ErrExist)))
	got, readErr := os.ReadFile(dst)
	qt.Assert(t, qt.IsNil(readErr))
	qt.Check(t, qt.Equals(string(got), "existing-data"))
}

// A-01 (P0): Even after a successful MarkFileReleased (f.released == true), if the
// marker file was replaced by an unrelated file, MarkFileDiscarded must NOT delete it.
func TestDiscardAfterReleaseDoesNotDeleteReplacedUnownedMarker(t *testing.T) {
	baseDir := t.TempDir()
	info, ih := testTwoFileInfo()
	cl := NewFileOpts(NewFileClientOpts{
		ClientBaseDir:   baseDir,
		PieceCompletion: NewMapPieceCompletion(),
		UsePartFiles:    g.Some(false),
		DisableMmap:     true,
	})
	defer cl.Close()
	torImpl, err := cl.OpenTorrent(context.Background(), info, ih)
	qt.Assert(t, qt.IsNil(err))
	defer torImpl.Close()
	tor := &Torrent{torImpl}

	fileA := filepath.Join(baseDir, "bundle", "a.bin")
	qt.Assert(t, qt.IsNil(os.MkdirAll(filepath.Dir(fileA), 0o755)))
	qt.Assert(t, qt.IsNil(os.WriteFile(fileA, []byte("0123456789"), 0o644)))

	qt.Assert(t, qt.IsNil(tor.MarkFileReleased(0)))
	markerPath := fileA + ".released"
	qt.Assert(t, qt.IsNil(os.Remove(markerPath)))
	qt.Assert(t, qt.IsNil(os.WriteFile(markerPath, []byte("unrelated-user-file"), 0o644)))

	qt.Assert(t, qt.IsNil(tor.MarkFileDiscarded(0)))
	got, err := os.ReadFile(markerPath)
	qt.Assert(t, qt.IsNil(err))
	qt.Check(t, qt.Equals(string(got), "unrelated-user-file"))
}

// A-01 (P0): Released piece I/O (WriteTo / WriteAt) must require actual multi-file
// boundary membership AND reject sibling torrent payload paths, so a sibling file
// literally named "a.bin.released.0" can never be read as a fragment or overwritten.
func TestReleasedNonBoundaryPieceIONeverTouchesSiblingPayload(t *testing.T) {
	baseDir := t.TempDir()
	info := &metainfo.Info{
		Name:        "collide",
		PieceLength: 8,
		Pieces:      make([]byte, 40),
		Files: []metainfo.FileInfo{
			{Path: []string{"a.bin"}, Length: 8},
			{Path: []string{"a.bin.released.0"}, Length: 8},
		},
	}
	ih := metainfo.HashBytes([]byte("collide-info"))
	cl := NewFileOpts(NewFileClientOpts{
		ClientBaseDir:   baseDir,
		PieceCompletion: NewMapPieceCompletion(),
		UsePartFiles:    g.Some(false),
		DisableMmap:     true,
	})
	defer cl.Close()
	torImpl, err := cl.OpenTorrent(context.Background(), info, ih)
	qt.Assert(t, qt.IsNil(err))
	defer torImpl.Close()
	tor := &Torrent{torImpl}

	fileA := filepath.Join(baseDir, "collide", "a.bin")
	sibling := filepath.Join(baseDir, "collide", "a.bin.released.0")
	qt.Assert(t, qt.IsNil(os.MkdirAll(filepath.Dir(fileA), 0o755)))
	qt.Assert(t, qt.IsNil(os.WriteFile(fileA, []byte("AAAAAAAA"), 0o644)))
	qt.Assert(t, qt.IsNil(os.WriteFile(sibling, []byte("SIBLING!"), 0o644)))

	// Piece 0 is wholly inside a.bin (not a boundary piece); releasing a.bin succeeds.
	qt.Assert(t, qt.IsNil(tor.MarkFileReleased(0)))

	// Reading piece 0 (e.g. during forced verification) must return ErrFileReleased, NOT read sibling!
	var buf bytes.Buffer
	_, readErr := tor.Piece(info.Piece(0)).WriteTo(&buf)
	qt.Assert(t, qt.ErrorIs(readErr, ErrFileReleased))
	qt.Check(t, qt.Equals(buf.Len(), 0))

	// Writing piece 0 must return ErrFileReleased and NEVER overwrite sibling!
	_, writeErr := tor.Piece(info.Piece(0)).WriteAt([]byte("CORRUPT!"), 0)
	qt.Assert(t, qt.ErrorIs(writeErr, ErrFileReleased))

	gotSibling, err := os.ReadFile(sibling)
	qt.Assert(t, qt.IsNil(err))
	qt.Check(t, qt.Equals(string(gotSibling), "SIBLING!"))
}

func TestReverifiedReleasedBoundaryCheckpointUsesFragmentPath(t *testing.T) {
	baseDir := t.TempDir()
	info, ih := testTwoFileInfo()

	// Use buffered persistent completion to exercise torrentCheckpointBuffer.checkpoint().
	open := func(pc PieceCompletion) (ClientImplCloser, *Torrent) {
		cl := NewFileOpts(NewFileClientOpts{
			ClientBaseDir:   baseDir,
			PieceCompletion: pc,
			UsePartFiles:    g.Some(false),
			DisableMmap:     true,
			KeepFileModes:   true,
		})
		torImpl, err := cl.OpenTorrent(context.Background(), info, ih)
		qt.Assert(t, qt.IsNil(err))
		return cl, &Torrent{torImpl}
	}

	pc1 := newBufferedPieceCompletion(NewMapPieceCompletion())
	cl1, tor1 := open(pc1)
	_, err := tor1.Piece(info.Piece(0)).WriteAt([]byte("01234567"), 0)
	qt.Assert(t, qt.IsNil(err))
	qt.Assert(t, qt.IsNil(tor1.Piece(info.Piece(0)).MarkComplete()))
	_, err = tor1.Piece(info.Piece(1)).WriteAt([]byte("89ABCDEF"), 0)
	qt.Assert(t, qt.IsNil(err))
	qt.Assert(t, qt.IsNil(tor1.Piece(info.Piece(1)).MarkComplete()))
	qt.Assert(t, qt.IsNil(tor1.MarkFileReleased(0)))
	qt.Assert(t, qt.IsNil(tor1.Close()))
	qt.Assert(t, qt.IsNil(cl1.Close()))

	// Reopen with fresh buffered completion: boundary piece 1 reverifies and marks complete,
	// queueing a checkpoint target. Releasing file 1 forces checkpoint() which must flush
	// a.bin.released.1 (NOT the deleted a.bin!) without ENOENT.
	pc2 := newBufferedPieceCompletion(NewMapPieceCompletion())
	cl2, tor2 := open(pc2)
	defer cl2.Close()
	defer tor2.Close()
	qt.Assert(t, qt.IsNil(tor2.Piece(info.Piece(1)).MarkComplete()))
	qt.Assert(t, qt.IsNil(tor2.MarkFileReleased(1)))
}

func TestConcurrentWriteAndReleaseSerializesOnFileMutex(t *testing.T) {
	baseDir := t.TempDir()
	info, ih := testTwoFileInfo()
	cl := NewFileOpts(NewFileClientOpts{
		ClientBaseDir:   baseDir,
		PieceCompletion: NewMapPieceCompletion(),
		UsePartFiles:    g.Some(false),
		DisableMmap:     true,
		KeepFileModes:   true,
	})
	defer cl.Close()
	torImpl, err := cl.OpenTorrent(context.Background(), info, ih)
	qt.Assert(t, qt.IsNil(err))
	defer torImpl.Close()
	tor := &Torrent{torImpl}

	p0 := tor.Piece(info.Piece(0))
	p1 := tor.Piece(info.Piece(1))
	_, err = p0.WriteAt([]byte("01234567"), 0)
	qt.Assert(t, qt.IsNil(err))
	_, err = p1.WriteAt([]byte("89ABCDEF"), 0)
	qt.Assert(t, qt.IsNil(err))

	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 50 {
			_, _ = p0.WriteAt([]byte("01234567"), 0)
		}
	}()
	qt.Assert(t, qt.IsNil(tor.MarkFileReleased(0)))
	<-done

	// After release completes, original a.bin must remain absent (never recreated by a racy write).
	_, err = os.Stat(filepath.Join(baseDir, "bundle", "a.bin"))
	qt.Check(t, qt.IsTrue(errors.Is(err, os.ErrNotExist)))
}
