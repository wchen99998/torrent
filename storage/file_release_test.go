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
