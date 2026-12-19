package stream

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	g "github.com/anacrolix/generics"
	"github.com/go-quicktest/qt"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/internal/testutil"
	"github.com/anacrolix/torrent/metainfo"
	"github.com/anacrolix/torrent/storage"
)

func newCompletedTorrent(t *testing.T) (*torrent.Client, *torrent.Torrent, string) {
	baseDir := t.TempDir()
	spec := testutil.Torrent{
		Name: "payload",
		Files: []testutil.File{
			{Name: "a.bin", Data: "aa"},
			{Name: "b.bin", Data: "bb"},
			{Name: "c.bin", Data: "cc"},
		},
	}
	mi, _ := spec.Generate(2)
	qt.Assert(t, qt.IsNil(os.MkdirAll(filepath.Join(baseDir, "payload"), 0o755)))
	for _, file := range spec.Files {
		qt.Assert(t, qt.IsNil(os.WriteFile(filepath.Join(baseDir, "payload", file.Name), []byte(file.Data), 0o666)))
	}
	cfg := torrent.TestingConfig(t)
	cfg.DataDir = baseDir
	st := storage.NewFileOpts(storage.NewFileClientOpts{
		ClientBaseDir: baseDir,
		UsePartFiles:  g.Some(false),
		DisableMmap:   true,
		KeepFileModes: true,
	})
	t.Cleanup(func() { _ = st.Close() })
	cfg.DefaultStorage = st
	cl, err := torrent.NewClient(cfg)
	qt.Assert(t, qt.IsNil(err))
	t.Cleanup(func() { cl.Close() })
	tor, err := cl.AddTorrent(&mi)
	qt.Assert(t, qt.IsNil(err))
	qt.Assert(t, qt.IsNil(tor.VerifyData()))
	return cl, tor, baseDir
}

func TestFilesSelectedIndexesAndMaxActive(t *testing.T) {
	_, tor, _ := newCompletedTorrent(t)
	var got []int
	err := Files(context.Background(), tor, FilesOptions{
		FileIndexes: []int{0, 2},
		MaxActive:   1,
	}, func(ctx context.Context, lease *FileLease) error {
		got = append(got, lease.Index)
		snapshots := tor.FileSnapshots()
		active := 0
		for _, snapshot := range snapshots {
			switch snapshot.Index {
			case 0, 2:
				if snapshot.Priority != torrent.PiecePriorityNone {
					active++
				}
			default:
				qt.Check(t, qt.Equals(snapshot.Priority, torrent.PiecePriorityNone))
			}
		}
		qt.Check(t, qt.IsTrue(active <= 1))
		_, err := io.Copy(io.Discard, lease.Reader)
		if err != nil {
			return err
		}
		return lease.Release(ctx)
	})
	qt.Assert(t, qt.IsNil(err))
	qt.Check(t, qt.DeepEquals(got, []int{0, 2}))
}

func TestFilesRequireExplicitReleaseAndWaitFinalized(t *testing.T) {
	_, tor, _ := newCompletedTorrent(t)
	leases := make(chan *FileLease, 2)
	done := make(chan error, 1)
	go func() {
		done <- Files(context.Background(), tor, FilesOptions{
			FileIndexes:            []int{0, 1},
			MaxActive:              1,
			RequireExplicitRelease: true,
		}, func(ctx context.Context, lease *FileLease) error {
			leases <- lease
			return nil
		})
	}()

	first := receiveLease(t, leases, "first")
	waitDone := make(chan error, 1)
	go func() {
		waitDone <- first.WaitFinalized(context.Background())
	}()

	select {
	case second := <-leases:
		t.Fatalf("second lease %d started before first was released", second.Index)
	case <-time.After(100 * time.Millisecond):
	}
	qt.Assert(t, qt.IsNil(first.Release(context.Background())))
	qt.Assert(t, qt.IsNil(<-waitDone))

	// Already finalized lease returns immediately even with canceled context.
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	qt.Assert(t, qt.IsNil(first.WaitFinalized(canceledCtx)))

	second := receiveLease(t, leases, "second")
	qt.Assert(t, qt.IsNil(second.Release(context.Background())))
	qt.Assert(t, qt.IsNil(<-done))
}

func TestFilesHandlesCompletedFilesOutOfOrder(t *testing.T) {
	baseDir := t.TempDir()
	spec := testutil.Torrent{
		Name: "payload",
		Files: []testutil.File{
			{Name: "a.bin", Data: "aa"},
			{Name: "b.bin", Data: "bb"},
		},
	}
	mi, _ := spec.Generate(2)
	qt.Assert(t, qt.IsNil(os.MkdirAll(filepath.Join(baseDir, "payload"), 0o755)))
	qt.Assert(t, qt.IsNil(os.WriteFile(filepath.Join(baseDir, "payload", "b.bin"), []byte("bb"), 0o666)))
	cfg := torrent.TestingConfig(t)
	cfg.DataDir = baseDir
	st := storage.NewFileOpts(storage.NewFileClientOpts{
		ClientBaseDir: baseDir,
		UsePartFiles:  g.Some(false),
		DisableMmap:   true,
		KeepFileModes: true,
	})
	t.Cleanup(func() { _ = st.Close() })
	cfg.DefaultStorage = st
	cl, err := torrent.NewClient(cfg)
	qt.Assert(t, qt.IsNil(err))
	t.Cleanup(func() { cl.Close() })
	tor, err := cl.AddTorrent(&mi)
	qt.Assert(t, qt.IsNil(err))
	qt.Assert(t, qt.IsNil(tor.VerifyData()))
	qt.Assert(t, qt.Equals(tor.Files()[0].Completed(), int64(0)))
	qt.Assert(t, qt.Equals(tor.Files()[1].Completed(), int64(2)))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var got []int
	err = Files(ctx, tor, FilesOptions{
		FileIndexes: []int{0, 1},
		MaxActive:   2,
	}, func(ctx context.Context, lease *FileLease) error {
		got = append(got, lease.Index)
		qt.Assert(t, qt.Equals(lease.Index, 1))
		qt.Assert(t, qt.IsNil(lease.Release(context.Background())))
		cancel()
		return nil
	})
	qt.Assert(t, qt.ErrorIs(err, context.Canceled))
	qt.Check(t, qt.DeepEquals(got, []int{1}))
}

func TestFilesDynamicSelectionChangesActiveFile(t *testing.T) {
	baseDir := t.TempDir()
	spec := testutil.Torrent{
		Name: "payload",
		Files: []testutil.File{
			{Name: "a.bin", Data: "aa"},
			{Name: "b.bin", Data: "bb"},
		},
	}
	mi, _ := spec.Generate(2)
	qt.Assert(t, qt.IsNil(os.MkdirAll(filepath.Join(baseDir, "payload"), 0o755)))
	qt.Assert(t, qt.IsNil(os.WriteFile(filepath.Join(baseDir, "payload", "b.bin"), []byte("bb"), 0o666)))
	cfg := torrent.TestingConfig(t)
	cfg.DataDir = baseDir
	st := storage.NewFileOpts(storage.NewFileClientOpts{
		ClientBaseDir: baseDir,
		UsePartFiles:  g.Some(false),
		DisableMmap:   true,
		KeepFileModes: true,
	})
	t.Cleanup(func() { _ = st.Close() })
	cfg.DefaultStorage = st
	cl, err := torrent.NewClient(cfg)
	qt.Assert(t, qt.IsNil(err))
	t.Cleanup(func() { cl.Close() })
	tor, err := cl.AddTorrent(&mi)
	qt.Assert(t, qt.IsNil(err))
	qt.Assert(t, qt.IsNil(tor.VerifyData()))

	controller := NewFileSelectionController([]int{0})
	leases := make(chan *FileLease, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- Files(ctx, tor, FilesOptions{
			Selection:              controller,
			MaxActive:              1,
			RequireExplicitRelease: true,
		}, func(ctx context.Context, lease *FileLease) error {
			leases <- lease
			return nil
		})
	}()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		snapshots := tor.FileSnapshots()
		if snapshots[0].Priority != torrent.PiecePriorityNone &&
			snapshots[1].Priority == torrent.PiecePriorityNone {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	snapshots := tor.FileSnapshots()
	qt.Assert(t, qt.Not(qt.Equals(snapshots[0].Priority, torrent.PiecePriorityNone)))
	qt.Assert(t, qt.Equals(snapshots[1].Priority, torrent.PiecePriorityNone))

	qt.Assert(t, qt.IsNil(controller.SetSelectedFileIndexes([]int{1})))
	lease := receiveLease(t, leases, "selected")
	qt.Assert(t, qt.Equals(lease.Index, 1))
	qt.Assert(t, qt.IsNil(lease.Release(context.Background())))
	controller.Close()
	qt.Assert(t, qt.IsNil(<-done))
	qt.Check(t, qt.IsTrue(lease.Released()))
	qt.Check(t, qt.IsTrue(tor.FileSnapshots()[1].Released))
}

func TestFileSelectionControllerClonesAndClose(t *testing.T) {
	indexes := []int{0, 1}
	controller := NewFileSelectionController(indexes)
	indexes[0] = 9
	qt.Check(t, qt.DeepEquals(controller.SelectedFileIndexes(), []int{0, 1}))

	selected := controller.SelectedFileIndexes()
	selected[0] = 8
	qt.Check(t, qt.DeepEquals(controller.SelectedFileIndexes(), []int{0, 1}))
	qt.Assert(t, qt.IsNil(controller.SetSelectedFileIndexes([]int{2})))
	qt.Check(t, qt.DeepEquals(controller.SelectedFileIndexes(), []int{2}))

	controller.Close()
	qt.Check(t, qt.IsNotNil(controller.SetSelectedFileIndexes([]int{1})))
}

func TestFilesDynamicSelectionRejectsInvalidIndex(t *testing.T) {
	_, tor, _ := newCompletedTorrent(t)
	controller := NewFileSelectionController([]int{99})
	err := Files(context.Background(), tor, FilesOptions{
		Selection: controller,
	}, func(context.Context, *FileLease) error {
		t.Fatal("handler should not be called")
		return nil
	})
	qt.Check(t, qt.ErrorMatches(err, `.*file index 99 not found.*`))
}

func TestFilesDynamicSelectionKeepsLeaseActiveUntilRelease(t *testing.T) {
	_, tor, _ := newCompletedTorrent(t)
	controller := NewFileSelectionController([]int{0})
	leases := make(chan *FileLease, 2)
	done := make(chan error, 1)
	go func() {
		done <- Files(context.Background(), tor, FilesOptions{
			Selection:              controller,
			MaxActive:              1,
			RequireExplicitRelease: true,
		}, func(ctx context.Context, lease *FileLease) error {
			leases <- lease
			return nil
		})
	}()

	first := receiveLease(t, leases, "first")
	qt.Assert(t, qt.Equals(first.Index, 0))
	qt.Assert(t, qt.IsNil(controller.SetSelectedFileIndexes([]int{1})))
	select {
	case second := <-leases:
		t.Fatalf("second lease %d started before first was released", second.Index)
	case <-time.After(100 * time.Millisecond):
	}

	qt.Assert(t, qt.IsNil(first.Release(context.Background())))
	second := receiveLease(t, leases, "second")
	qt.Assert(t, qt.Equals(second.Index, 1))
	qt.Assert(t, qt.IsNil(second.Release(context.Background())))
	controller.Close()
	qt.Assert(t, qt.IsNil(<-done))
	qt.Check(t, qt.IsTrue(first.Released()))
	qt.Check(t, qt.IsTrue(second.Released()))
}

func TestFilesNoSelectedFiles(t *testing.T) {
	_, tor, _ := newCompletedTorrent(t)
	called := false
	err := Files(context.Background(), tor, FilesOptions{FileIndexes: []int{}}, func(context.Context, *FileLease) error {
		called = true
		return nil
	})
	qt.Assert(t, qt.IsNil(err))
	qt.Check(t, qt.IsFalse(called))
}

func TestFilesAutoReleaseAndHardlinkStaging(t *testing.T) {
	_, tor, baseDir := newCompletedTorrent(t)
	staged := filepath.Join(baseDir, "staged-a.bin")
	err := Files(context.Background(), tor, FilesOptions{FileIndexes: []int{0}}, func(ctx context.Context, lease *FileLease) error {
		src := filepath.Join(baseDir, filepath.FromSlash(lease.Path))
		if err := os.Link(src, staged); err != nil {
			return err
		}
		return lease.Release(ctx)
	})
	qt.Assert(t, qt.IsNil(err))
	_, err = os.Stat(filepath.Join(baseDir, "payload", "a.bin"))
	qt.Check(t, qt.IsTrue(errors.Is(err, os.ErrNotExist)))
	data, err := os.ReadFile(staged)
	qt.Assert(t, qt.IsNil(err))
	qt.Check(t, qt.Equals(string(data), "aa"))
}

type testReadCloser struct {
	closeErr error
}

func (r testReadCloser) Read([]byte) (int, error) {
	return 0, io.EOF
}

func (r testReadCloser) Close() error {
	return r.closeErr
}

func TestFileLeaseReleaseSucceedsStorageDespiteCloseError(t *testing.T) {
	_, tor, baseDir := newCompletedTorrent(t)
	lease := newLease(context.Background(), tor.Files()[0], 0)
	qt.Check(t, qt.IsFalse(lease.Finalized()))
	qt.Check(t, qt.IsFalse(lease.Released()))
	qt.Check(t, qt.IsFalse(lease.Discarded()))
	closeErr := errors.New("close error")
	// Wrap in limitedReadCloser to exercise the production sync.Once cached close error path.
	lease.Reader = newLimitedReadCloser(testReadCloser{closeErr: closeErr}, 2)

	err := lease.Release(context.Background())
	qt.Assert(t, qt.ErrorIs(err, closeErr))
	qt.Check(t, qt.IsTrue(lease.wasFinalized()))
	qt.Check(t, qt.IsTrue(lease.Finalized()))
	qt.Check(t, qt.IsTrue(lease.Released()))
	qt.Check(t, qt.IsFalse(lease.Discarded()))
	qt.Check(t, qt.IsNil(lease.WaitFinalized(context.Background())))

	// Storage must have been released despite the reader close error.
	_, statErr := os.Stat(filepath.Join(baseDir, "payload", "a.bin"))
	qt.Check(t, qt.IsTrue(errors.Is(statErr, os.ErrNotExist)))

	// Subsequent Release call is a clean idempotent no-op.
	qt.Assert(t, qt.IsNil(lease.Release(context.Background())))
}

func TestFileLeaseReleaseRetryAfterCanceledContext(t *testing.T) {
	_, tor, _ := newCompletedTorrent(t)
	lease := newLease(context.Background(), tor.Files()[0], 0)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := lease.Release(ctx)
	qt.Assert(t, qt.ErrorIs(err, context.Canceled))
	qt.Check(t, qt.IsFalse(lease.wasFinalized()))

	qt.Assert(t, qt.IsNil(lease.Release(context.Background())))
	qt.Check(t, qt.IsTrue(lease.wasFinalized()))
}

func TestFilesExplicitDiscard(t *testing.T) {
	_, tor, baseDir := newCompletedTorrent(t)
	var discarded *FileLease
	err := Files(context.Background(), tor, FilesOptions{FileIndexes: []int{1}}, func(ctx context.Context, lease *FileLease) error {
		discarded = lease
		return lease.Discard(ctx)
	})
	qt.Assert(t, qt.IsNil(err))
	_, err = os.Stat(filepath.Join(baseDir, "payload", "b.bin"))
	qt.Check(t, qt.IsTrue(errors.Is(err, os.ErrNotExist)))
	qt.Check(t, qt.Equals(tor.Files()[1].Completed(), int64(0)))
	qt.Check(t, qt.IsTrue(discarded.Finalized()))
	qt.Check(t, qt.IsFalse(discarded.Released()))
	qt.Check(t, qt.IsTrue(discarded.Discarded()))
	qt.Check(t, qt.IsFalse(discarded.Retained()))
}

func TestFilesExplicitRetainKeepsFileIntact(t *testing.T) {
	_, tor, baseDir := newCompletedTorrent(t)
	var retained *FileLease
	handlerErr := errors.New("shutdown canceled")
	err := Files(context.Background(), tor, FilesOptions{FileIndexes: []int{0}}, func(ctx context.Context, lease *FileLease) error {
		retained = lease
		if err := lease.Retain(); err != nil {
			return err
		}
		return handlerErr
	})
	qt.Assert(t, qt.ErrorIs(err, handlerErr))
	qt.Check(t, qt.IsTrue(retained.Finalized()))
	qt.Check(t, qt.IsTrue(retained.Retained()))
	qt.Check(t, qt.IsFalse(retained.Released()))
	qt.Check(t, qt.IsFalse(retained.Discarded()))
	qt.Check(t, qt.IsNil(retained.WaitFinalized(context.Background())))

	// File stays intact on disk with no .released marker, and piece stays complete.
	data, err := os.ReadFile(filepath.Join(baseDir, "payload", "a.bin"))
	qt.Assert(t, qt.IsNil(err))
	qt.Check(t, qt.Equals(string(data), "aa"))
	_, err = os.Stat(filepath.Join(baseDir, "payload", "a.bin.released"))
	qt.Check(t, qt.IsTrue(errors.Is(err, os.ErrNotExist)))
	qt.Check(t, qt.Equals(tor.Files()[0].Completed(), int64(2)))
	qt.Check(t, qt.Equals(tor.FileSnapshots()[0].Priority, torrent.PiecePriorityNone))
}

func TestFilesRequireExplicitReleaseErrorRetainsFile(t *testing.T) {
	_, tor, baseDir := newCompletedTorrent(t)
	handlerErr := errors.New("transient failure")
	err := Files(context.Background(), tor, FilesOptions{
		FileIndexes:            []int{0},
		RequireExplicitRelease: true,
	}, func(ctx context.Context, lease *FileLease) error {
		return handlerErr
	})
	qt.Assert(t, qt.ErrorIs(err, handlerErr))
	data, err := os.ReadFile(filepath.Join(baseDir, "payload", "a.bin"))
	qt.Assert(t, qt.IsNil(err))
	qt.Check(t, qt.Equals(string(data), "aa"))
	_, err = os.Stat(filepath.Join(baseDir, "payload", "a.bin.released"))
	qt.Check(t, qt.IsTrue(errors.Is(err, os.ErrNotExist)))
}

func TestFilesDynamicSelectionEmptySliceSelectsNoneAndRetainDoesNotLoop(t *testing.T) {
	_, tor, _ := newCompletedTorrent(t)
	// Non-nil empty slice must select NO files (not all files).
	emptyController := NewFileSelectionController([]int{})
	qt.Assert(t, qt.IsNotNil(emptyController.SelectedFileIndexes()))
	qt.Assert(t, qt.HasLen(emptyController.SelectedFileIndexes(), 0))
	emptyController.Close()
	called := 0
	err := Files(context.Background(), tor, FilesOptions{
		Selection: emptyController,
	}, func(context.Context, *FileLease) error {
		called++
		return nil
	})
	qt.Assert(t, qt.IsNil(err))
	qt.Check(t, qt.Equals(called, 0))

	// Retaining a file with nil error in dynamic selection must not tight-loop.
	controller := NewFileSelectionController([]int{0})
	calls := 0
	done := make(chan error, 1)
	go func() {
		done <- Files(context.Background(), tor, FilesOptions{
			Selection:              controller,
			MaxActive:              1,
			RequireExplicitRelease: true,
		}, func(ctx context.Context, lease *FileLease) error {
			calls++
			if err := lease.Retain(); err != nil {
				return err
			}
			controller.Close()
			return nil
		})
	}()
	qt.Assert(t, qt.IsNil(<-done))
	qt.Check(t, qt.Equals(calls, 1))
}

type blockingCloseReader struct {
	started chan struct{}
	unblock chan struct{}
}

func (r blockingCloseReader) Read([]byte) (int, error) { return 0, io.EOF }
func (r blockingCloseReader) Close() error {
	close(r.started)
	<-r.unblock
	return nil
}

func TestWaitFinalizedReturnsOnCancelWhileFinalizeBlocked(t *testing.T) {
	_, tor, _ := newCompletedTorrent(t)
	lease := newLease(context.Background(), tor.Files()[0], 0)
	br := blockingCloseReader{started: make(chan struct{}), unblock: make(chan struct{})}
	lease.Reader = br

	releaseDone := make(chan error, 1)
	go func() {
		releaseDone <- lease.Release(context.Background())
	}()
	<-br.started

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	err := lease.WaitFinalized(ctx)
	qt.Assert(t, qt.ErrorIs(err, context.DeadlineExceeded))

	close(br.unblock)
	qt.Assert(t, qt.IsNil(<-releaseDone))
}

func TestFilesHandlerError(t *testing.T) {
	_, tor, baseDir := newCompletedTorrent(t)
	handlerErr := errors.New("handler error")
	err := Files(context.Background(), tor, FilesOptions{FileIndexes: []int{0}}, func(ctx context.Context, lease *FileLease) error {
		return handlerErr
	})
	qt.Check(t, qt.ErrorIs(err, handlerErr))
	// Non-cancel handler error must Retain (never destructively Release) storage.
	data, readErr := os.ReadFile(filepath.Join(baseDir, "payload", "a.bin"))
	qt.Assert(t, qt.IsNil(readErr))
	qt.Check(t, qt.Equals(string(data), "aa"))
	_, statErr := os.Stat(filepath.Join(baseDir, "payload", "a.bin.released"))
	qt.Check(t, qt.IsTrue(errors.Is(statErr, os.ErrNotExist)))
}

func TestFilesSiblingHandlerErrorCancelsPendingLease(t *testing.T) {
	_, tor, baseDir := newCompletedTorrent(t)
	siblingErr := errors.New("sibling failed")
	lease0Ready := make(chan *FileLease, 1)
	lease0Waiting := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- Files(context.Background(), tor, FilesOptions{
			FileIndexes:            []int{0, 1},
			MaxActive:              2,
			RequireExplicitRelease: true,
		}, func(ctx context.Context, lease *FileLease) error {
			if lease.Index == 0 {
				lease0Ready <- lease
				close(lease0Waiting)
				return nil // never explicitly finalized
			}
			// Deterministic barrier: wait until file 0 has returned nil and entered waitFinalized.
			select {
			case <-lease0Waiting:
			case <-ctx.Done():
				return ctx.Err()
			}
			return siblingErr
		})
	}()

	lease0 := receiveLease(t, lease0Ready, "lease0")
	select {
	case err := <-done:
		qt.Assert(t, qt.ErrorIs(err, siblingErr))
	case <-time.After(3 * time.Second):
		t.Fatal("Files hung waiting on sibling lease after fatal error")
	}
	// File 0's unfinalized lease must have been cleanly retained and its reader closed.
	qt.Check(t, qt.IsTrue(lease0.Retained()))
	qt.Check(t, qt.IsTrue(lease0.Finalized()))
	data, err := os.ReadFile(filepath.Join(baseDir, "payload", "a.bin"))
	qt.Assert(t, qt.IsNil(err))
	qt.Check(t, qt.Equals(string(data), "aa"))
}

func TestFilesExplicitReleaseCancelClosesReaderAndRetains(t *testing.T) {
	_, tor, baseDir := newCompletedTorrent(t)
	ctx, cancel := context.WithCancel(context.Background())
	leases := make(chan *FileLease, 1)
	done := make(chan error, 1)
	go func() {
		done <- Files(ctx, tor, FilesOptions{
			FileIndexes:            []int{0},
			MaxActive:              1,
			RequireExplicitRelease: true,
		}, func(ctx context.Context, lease *FileLease) error {
			leases <- lease
			return nil
		})
	}()

	lease := receiveLease(t, leases, "lease")
	cancel()
	select {
	case err := <-done:
		qt.Assert(t, qt.ErrorIs(err, context.Canceled))
	case <-time.After(3 * time.Second):
		t.Fatal("Files did not exit after cancel")
	}
	qt.Check(t, qt.IsTrue(lease.Retained()))
	qt.Check(t, qt.IsTrue(lease.Finalized()))
	qt.Check(t, qt.Equals(tor.FileSnapshots()[0].Priority, torrent.PiecePriorityNone))
	data, err := os.ReadFile(filepath.Join(baseDir, "payload", "a.bin"))
	qt.Assert(t, qt.IsNil(err))
	qt.Check(t, qt.Equals(string(data), "aa"))
}

func TestFilesHandlerPanicContainedAndRetains(t *testing.T) {
	_, tor, baseDir := newCompletedTorrent(t)
	err := Files(context.Background(), tor, FilesOptions{
		FileIndexes: []int{0, 1},
		MaxActive:   2,
	}, func(ctx context.Context, lease *FileLease) error {
		if lease.Index == 0 {
			panic("boom in callback")
		}
		<-ctx.Done()
		return ctx.Err()
	})
	qt.Assert(t, qt.IsNotNil(err))
	qt.Check(t, qt.StringContains(err.Error(), "panic"))
	data, readErr := os.ReadFile(filepath.Join(baseDir, "payload", "a.bin"))
	qt.Assert(t, qt.IsNil(readErr))
	qt.Check(t, qt.Equals(string(data), "aa"))
}

func TestFilesStallRotationAndDescendingPriority(t *testing.T) {
	baseDir := t.TempDir()
	spec := testutil.Torrent{
		Name: "payload",
		Files: []testutil.File{
			{Name: "a.bin", Data: "aa"},
			{Name: "b.bin", Data: "bb"},
			{Name: "c.bin", Data: "cc"},
		},
	}
	mi, _ := spec.Generate(2)
	qt.Assert(t, qt.IsNil(os.MkdirAll(filepath.Join(baseDir, "payload"), 0o755)))
	// Only c.bin is locally complete; a.bin and b.bin have 0 availability.
	qt.Assert(t, qt.IsNil(os.WriteFile(filepath.Join(baseDir, "payload", "c.bin"), []byte("cc"), 0o666)))
	cfg := torrent.TestingConfig(t)
	cfg.DataDir = baseDir
	st := storage.NewFileOpts(storage.NewFileClientOpts{
		ClientBaseDir: baseDir,
		UsePartFiles:  g.Some(false),
		DisableMmap:   true,
		KeepFileModes: true,
	})
	t.Cleanup(func() { _ = st.Close() })
	cfg.DefaultStorage = st
	cl, err := torrent.NewClient(cfg)
	qt.Assert(t, qt.IsNil(err))
	t.Cleanup(func() { cl.Close() })
	tor, err := cl.AddTorrent(&mi)
	qt.Assert(t, qt.IsNil(err))
	qt.Assert(t, qt.IsNil(tor.VerifyData()))

	// 1. Dynamic selection: start with unavailable file 0 only (holding the sole MaxActive=1 slot),
	// then add locally-complete file 2; stall rotation must rotate out file 0 and complete file 2.
	ctrl := NewFileSelectionController([]int{0})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	got := make(chan int, 1)
	done := make(chan error, 1)
	go func() {
		done <- Files(ctx, tor, FilesOptions{
			Selection:          ctrl,
			MaxActive:          1,
			StallCheckInterval: 20 * time.Millisecond,
		}, func(ctx context.Context, lease *FileLease) error {
			got <- lease.Index
			_ = lease.Release(ctx)
			cancel()
			return nil
		})
	}()

	// Wait until file 0 is actively downloading at PiecePriorityHigh.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if tor.FileSnapshots()[0].Priority == torrent.PiecePriorityHigh {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	qt.Assert(t, qt.Equals(tor.FileSnapshots()[0].Priority, torrent.PiecePriorityHigh))

	// Now select both 0 and 2; stall rotation must yield file 0 and hand off file 2!
	qt.Assert(t, qt.IsNil(ctrl.SetSelectedFileIndexes([]int{0, 2})))
	select {
	case idx := <-got:
		qt.Check(t, qt.Equals(idx, 2))
	case <-time.After(3 * time.Second):
		t.Fatal("stall rotation did not rotate out unavailable file 0 for complete file 2")
	}
	qt.Assert(t, qt.ErrorIs(<-done, context.Canceled))

	// 2. Descending priority across active downloading window (MaxActive=2 on unavailable files 0 & 1):
	// Lead slot (0) must get PiecePriorityHigh, second slot (1) gets PiecePriorityNormal.
	ctx2, cancel2 := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel2()
	done2 := make(chan error, 1)
	go func() {
		done2 <- Files(ctx2, tor, FilesOptions{
			FileIndexes: []int{0, 1},
			MaxActive:   2,
		}, func(ctx context.Context, lease *FileLease) error {
			return nil
		})
	}()
	deadline = time.Now().Add(1500 * time.Millisecond)
	var p0, p1 torrent.PiecePriority
	for time.Now().Before(deadline) {
		snaps := tor.FileSnapshots()
		p0, p1 = snaps[0].Priority, snaps[1].Priority
		if p0 == torrent.PiecePriorityHigh && p1 == torrent.PiecePriorityNormal {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel2()
	<-done2
	qt.Check(t, qt.Equals(p0, torrent.PiecePriorityHigh))
	qt.Check(t, qt.Equals(p1, torrent.PiecePriorityNormal))
}

func TestFilesWaitAdmitHook(t *testing.T) {
	_, tor, _ := newCompletedTorrent(t)
	admitted := 0
	released := 0
	err := Files(context.Background(), tor, FilesOptions{
		FileIndexes: []int{0, 1},
		MaxActive:   1,
		WaitAdmit: func(ctx context.Context, f *torrent.File) (func(), error) {
			admitted++
			return func() { released++ }, nil
		},
	}, func(ctx context.Context, lease *FileLease) error {
		return lease.Release(ctx)
	})
	qt.Assert(t, qt.IsNil(err))
	qt.Check(t, qt.Equals(admitted, 2))
	qt.Check(t, qt.Equals(released, 2))
}

func TestFilesCancelledCompleteFileBeforeHandlerNotReleased(t *testing.T) {
	_, tor, baseDir := newCompletedTorrent(t)
	ctx, cancel := context.WithCancel(context.Background())
	admitEntered := make(chan struct{})
	unblockAdmit := make(chan struct{})
	handlerCalled := false

	done := make(chan error, 1)
	go func() {
		done <- Files(ctx, tor, FilesOptions{
			FileIndexes: []int{0},
			MaxActive:   1,
			WaitAdmit: func(admitCtx context.Context, f *torrent.File) (func(), error) {
				close(admitEntered)
				<-unblockAdmit
				// Return nil even though ctx was cancelled — worker must still check waitCtx.Err()!
				return func() {}, nil
			},
		}, func(ctx context.Context, lease *FileLease) error {
			handlerCalled = true
			return nil
		})
	}()

	<-admitEntered
	cancel()
	close(unblockAdmit)

	err := <-done
	qt.Assert(t, qt.ErrorIs(err, context.Canceled))
	qt.Check(t, qt.IsFalse(handlerCalled))
	// Already-complete file must NOT have been destructively released.
	data, readErr := os.ReadFile(filepath.Join(baseDir, "payload", "a.bin"))
	qt.Assert(t, qt.IsNil(readErr))
	qt.Check(t, qt.Equals(string(data), "aa"))
}

func TestFilesExplicitReleaseCancelWhileAsyncReaderActive(t *testing.T) {
	_, tor, _ := newCompletedTorrent(t)
	ctx, cancel := context.WithCancel(context.Background())
	leases := make(chan *FileLease, 1)
	done := make(chan error, 1)
	go func() {
		done <- Files(ctx, tor, FilesOptions{
			FileIndexes:            []int{0},
			MaxActive:              1,
			RequireExplicitRelease: true,
		}, func(ctx context.Context, lease *FileLease) error {
			leases <- lease
			return nil
		})
	}()

	lease := receiveLease(t, leases, "async-reader")
	readDone := make(chan struct{})
	go func() {
		defer close(readDone)
		buf := make([]byte, 1)
		for range 50 {
			_, err := lease.Reader.Read(buf)
			if err != nil {
				return
			}
		}
	}()
	cancel()
	<-readDone
	err := <-done
	qt.Assert(t, qt.ErrorIs(err, context.Canceled))
	qt.Check(t, qt.IsTrue(lease.Retained()))
}

func TestFilesAdmissionPanicContained(t *testing.T) {
	_, tor, _ := newCompletedTorrent(t)
	err := Files(context.Background(), tor, FilesOptions{
		FileIndexes: []int{0},
		MaxActive:   1,
		WaitAdmit: func(ctx context.Context, f *torrent.File) (func(), error) {
			panic("waitadmit boom")
		},
	}, func(ctx context.Context, lease *FileLease) error {
		t.Fatal("handler must not run")
		return nil
	})
	qt.Assert(t, qt.IsNotNil(err))
	qt.Check(t, qt.StringContains(err.Error(), "WaitAdmit panic"))

	err = Files(context.Background(), tor, FilesOptions{
		FileIndexes: []int{0},
		MaxActive:   1,
		WaitAdmit: func(ctx context.Context, f *torrent.File) (func(), error) {
			return func() { panic("release boom") }, nil
		},
	}, func(ctx context.Context, lease *FileLease) error {
		return lease.Retain()
	})
	qt.Assert(t, qt.IsNotNil(err))
	qt.Check(t, qt.StringContains(err.Error(), "WaitAdmit release panic"))
}

func TestFilesAdmissionBackpressureDoesNotDefeatStallRotation(t *testing.T) {
	baseDir := t.TempDir()
	spec := testutil.Torrent{
		Name: "payload",
		Files: []testutil.File{
			{Name: "a.bin", Data: "aa"},
			{Name: "b.bin", Data: "bb"},
		},
	}
	mi, _ := spec.Generate(2)
	qt.Assert(t, qt.IsNil(os.MkdirAll(filepath.Join(baseDir, "payload"), 0o755)))
	// Only b.bin is locally complete; a.bin has 0 availability.
	qt.Assert(t, qt.IsNil(os.WriteFile(filepath.Join(baseDir, "payload", "b.bin"), []byte("bb"), 0o666)))
	cfg := torrent.TestingConfig(t)
	cfg.DataDir = baseDir
	st := storage.NewFileOpts(storage.NewFileClientOpts{
		ClientBaseDir: baseDir,
		UsePartFiles:  g.Some(false),
		DisableMmap:   true,
		KeepFileModes: true,
	})
	t.Cleanup(func() { _ = st.Close() })
	cfg.DefaultStorage = st
	cl, err := torrent.NewClient(cfg)
	qt.Assert(t, qt.IsNil(err))
	t.Cleanup(func() { cl.Close() })
	tor, err := cl.AddTorrent(&mi)
	qt.Assert(t, qt.IsNil(err))
	qt.Assert(t, qt.IsNil(tor.VerifyData()))

	// 1-file admission semaphore with MaxActive=2: file 0 enters first (selected via dynamic controller),
	// then file 1 is added and blocks in WaitAdmit waiting for file 0's admission slot.
	admitSem := make(chan struct{}, 1)
	ctrl := NewFileSelectionController([]int{0})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	file0Admitted := make(chan struct{})
	got := make(chan int, 1)
	done := make(chan error, 1)
	go func() {
		done <- Files(ctx, tor, FilesOptions{
			Selection:          ctrl,
			MaxActive:          2,
			StallCheckInterval: 20 * time.Millisecond,
			WaitAdmit: func(admitCtx context.Context, f *torrent.File) (func(), error) {
				select {
				case admitSem <- struct{}{}:
					if f.Index() == 0 {
						select {
						case <-file0Admitted:
						default:
							close(file0Admitted)
						}
					}
					return func() { <-admitSem }, nil
				case <-admitCtx.Done():
					return nil, admitCtx.Err()
				}
			},
		}, func(ctx context.Context, lease *FileLease) error {
			got <- lease.Index
			_ = lease.Release(ctx)
			cancel()
			return nil
		})
	}()

	<-file0Admitted
	qt.Assert(t, qt.IsNil(ctrl.SetSelectedFileIndexes([]int{0, 1})))

	select {
	case idx := <-got:
		qt.Check(t, qt.Equals(idx, 1))
	case <-time.After(3 * time.Second):
		t.Fatal("stall rotation failed to rotate admitted file 0 when file 1 was waiting in WaitAdmit")
	}
	qt.Assert(t, qt.ErrorIs(<-done, context.Canceled))
}

func TestFilesIndependentAdmissionCancelPropagatesError(t *testing.T) {
	_, tor, _ := newCompletedTorrent(t)
	calls := 0
	err := Files(context.Background(), tor, FilesOptions{
		FileIndexes: []int{0},
		MaxActive:   1,
		WaitAdmit: func(ctx context.Context, f *torrent.File) (func(), error) {
			calls++
			// Return context.Canceled while scheduler's waitCtx is still live.
			return nil, context.Canceled
		},
	}, func(ctx context.Context, lease *FileLease) error {
		t.Fatal("handler must not run")
		return nil
	})
	qt.Assert(t, qt.ErrorIs(err, context.Canceled))
	qt.Check(t, qt.Equals(calls, 1))
}

func TestFilesContextCancellation(t *testing.T) {
	baseDir := t.TempDir()
	spec := testutil.Torrent{
		Name:  "payload",
		Files: []testutil.File{{Name: "a.bin", Data: "aa"}},
	}
	mi, _ := spec.Generate(2)
	cfg := torrent.TestingConfig(t)
	cfg.DataDir = baseDir
	st := storage.NewFileOpts(storage.NewFileClientOpts{
		ClientBaseDir: baseDir,
		UsePartFiles:  g.Some(false),
		DisableMmap:   true,
		KeepFileModes: true,
	})
	t.Cleanup(func() { _ = st.Close() })
	cfg.DefaultStorage = st
	cl, err := torrent.NewClient(cfg)
	qt.Assert(t, qt.IsNil(err))
	t.Cleanup(func() { cl.Close() })
	tor, err := cl.AddTorrent(&mi)
	qt.Assert(t, qt.IsNil(err))

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err = Files(ctx, tor, FilesOptions{FileIndexes: []int{0}}, func(context.Context, *FileLease) error {
		t.Fatal("handler should not be called")
		return nil
	})
	qt.Check(t, qt.ErrorIs(err, context.Canceled))
}

func receiveLease(t *testing.T, leases <-chan *FileLease, label string) *FileLease {
	t.Helper()
	select {
	case lease := <-leases:
		return lease
	case <-time.After(3 * time.Second):
		t.Fatalf("%s lease did not start", label)
		return nil
	}
}

// A-13: Scheduler must drop file download priority BEFORE granting handler entry
// so calling lease.Discard() does not immediately re-request discarded pieces.
func TestFilesHandlerHandoffDropsPriorityBeforeDiscard(t *testing.T) {
	_, tor, _ := newCompletedTorrent(t)
	var seenPrio torrent.PiecePriority
	var postDiscardPrio torrent.PiecePriority
	err := Files(context.Background(), tor, FilesOptions{
		FileIndexes: []int{0},
		MaxActive:   1,
	}, func(ctx context.Context, lease *FileLease) error {
		seenPrio = lease.File.Priority()
		if err := lease.Discard(ctx); err != nil {
			return err
		}
		postDiscardPrio = lease.File.Priority()
		return nil
	})
	qt.Assert(t, qt.IsNil(err))
	qt.Check(t, qt.Equals(seenPrio, torrent.PiecePriorityNone))
	qt.Check(t, qt.Equals(postDiscardPrio, torrent.PiecePriorityNone))
}

type closeWriterHookStorage struct {
	base    storage.ClientImpl
	onClose func(fileIndex int) error
}

func (s *closeWriterHookStorage) OpenTorrent(ctx context.Context, info *metainfo.Info, ih metainfo.Hash) (storage.TorrentImpl, error) {
	ti, err := s.base.OpenTorrent(ctx, info, ih)
	if err != nil {
		return ti, err
	}
	ti.CloseFileWriter = s.onClose
	return ti, nil
}

// A-08: Panics and errors inside CloseWriter must be caught/propagated and never
// crash the process or invoke the handler.
func TestFilesCloseWriterPanicAndErrorContained(t *testing.T) {
	runCase := func(t *testing.T, onClose func(int) error, checkErr func(error)) {
		t.Helper()
		baseDir := t.TempDir()
		spec := testutil.Torrent{
			Name:  "cw",
			Files: []testutil.File{{Name: "a.bin", Data: "aaaa"}, {Name: "b.bin", Data: "bbbb"}},
		}
		mi, _ := spec.Generate(4)
		qt.Assert(t, qt.IsNil(os.MkdirAll(filepath.Join(baseDir, "cw"), 0o755)))
		qt.Assert(t, qt.IsNil(os.WriteFile(filepath.Join(baseDir, "cw", "a.bin"), []byte("aaaa"), 0o644)))
		qt.Assert(t, qt.IsNil(os.WriteFile(filepath.Join(baseDir, "cw", "b.bin"), []byte("bbbb"), 0o644)))
		fileSt := storage.NewFileOpts(storage.NewFileClientOpts{
			ClientBaseDir: baseDir,
			UsePartFiles:  g.Some(false),
			DisableMmap:   true,
			KeepFileModes: true,
		})
		t.Cleanup(func() { _ = fileSt.Close() })
		cfg := torrent.TestingConfig(t)
		cfg.DataDir = baseDir
		cfg.DefaultStorage = &closeWriterHookStorage{base: fileSt, onClose: onClose}
		cl, err := torrent.NewClient(cfg)
		qt.Assert(t, qt.IsNil(err))
		t.Cleanup(func() { cl.Close() })
		tor, err := cl.AddTorrent(&mi)
		qt.Assert(t, qt.IsNil(err))

		handlerCalled := false
		err = Files(context.Background(), tor, FilesOptions{FileIndexes: []int{0}}, func(context.Context, *FileLease) error {
			handlerCalled = true
			return nil
		})
		qt.Check(t, qt.IsFalse(handlerCalled))
		checkErr(err)
	}

	t.Run("error", func(t *testing.T) {
		wantErr := errors.New("close writer failed")
		runCase(t, func(int) error { return wantErr }, func(err error) {
			qt.Assert(t, qt.ErrorIs(err, wantErr))
		})
	})

	t.Run("panic", func(t *testing.T) {
		runCase(t, func(int) error { panic("boom-close-writer") }, func(err error) {
			qt.Assert(t, qt.IsNotNil(err))
			qt.Check(t, qt.StringContains(err.Error(), "boom-close-writer"))
		})
	})
}

// A-06: Deselecting a file via FileSelectionController while CloseWriter runs must
// prevent handler admission even when handoffCh and changed are simultaneously ready.
func TestFilesDeselectDuringCloseWriterBlocksHandlerAdmission(t *testing.T) {
	baseDir := t.TempDir()
	spec := testutil.Torrent{
		Name:  "desel",
		Files: []testutil.File{{Name: "a.bin", Data: "aaaa"}, {Name: "b.bin", Data: "bbbb"}},
	}
	mi, _ := spec.Generate(4)
	qt.Assert(t, qt.IsNil(os.MkdirAll(filepath.Join(baseDir, "desel"), 0o755)))
	qt.Assert(t, qt.IsNil(os.WriteFile(filepath.Join(baseDir, "desel", "a.bin"), []byte("aaaa"), 0o644)))
	qt.Assert(t, qt.IsNil(os.WriteFile(filepath.Join(baseDir, "desel", "b.bin"), []byte("bbbb"), 0o644)))

	sel := NewFileSelectionController([]int{0})
	fileSt := storage.NewFileOpts(storage.NewFileClientOpts{
		ClientBaseDir: baseDir,
		UsePartFiles:  g.Some(false),
		DisableMmap:   true,
		KeepFileModes: true,
	})
	t.Cleanup(func() { _ = fileSt.Close() })
	cfg := torrent.TestingConfig(t)
	cfg.DataDir = baseDir
	cfg.DefaultStorage = &closeWriterHookStorage{
		base: fileSt,
		onClose: func(fileIndex int) error {
			// Deselect file 0 AND close controller right before worker offers handoffCh.
			_ = sel.SetSelectedFileIndexes([]int{})
			sel.Close()
			return nil
		},
	}
	cl, err := torrent.NewClient(cfg)
	qt.Assert(t, qt.IsNil(err))
	t.Cleanup(func() { cl.Close() })
	tor, err := cl.AddTorrent(&mi)
	qt.Assert(t, qt.IsNil(err))

	handlerCalled := false
	err = Files(context.Background(), tor, FilesOptions{
		Selection: sel,
		MaxActive: 1,
	}, func(context.Context, *FileLease) error {
		handlerCalled = true
		return nil
	})
	qt.Assert(t, qt.IsNil(err))
	qt.Check(t, qt.IsFalse(handlerCalled))
	qt.Check(t, qt.IsFalse(tor.Files()[0].Released()))
}
