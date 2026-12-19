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

func TestFileLeaseReleaseRetryAfterCloseError(t *testing.T) {
	_, tor, _ := newCompletedTorrent(t)
	lease := newLease(context.Background(), tor.Files()[0], 0)
	qt.Check(t, qt.IsFalse(lease.Finalized()))
	qt.Check(t, qt.IsFalse(lease.Released()))
	qt.Check(t, qt.IsFalse(lease.Discarded()))
	closeErr := errors.New("close error")
	lease.Reader = testReadCloser{closeErr: closeErr}

	err := lease.Release(context.Background())
	qt.Assert(t, qt.ErrorIs(err, closeErr))
	qt.Check(t, qt.IsFalse(lease.wasFinalized()))

	lease.Reader = testReadCloser{}
	qt.Assert(t, qt.IsNil(lease.Release(context.Background())))
	qt.Check(t, qt.IsTrue(lease.wasFinalized()))
	qt.Check(t, qt.IsTrue(lease.Finalized()))
	qt.Check(t, qt.IsTrue(lease.Released()))
	qt.Check(t, qt.IsFalse(lease.Discarded()))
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
	_, tor, _ := newCompletedTorrent(t)
	handlerErr := errors.New("handler error")
	err := Files(context.Background(), tor, FilesOptions{FileIndexes: []int{0}}, func(ctx context.Context, lease *FileLease) error {
		return handlerErr
	})
	qt.Check(t, qt.ErrorIs(err, handlerErr))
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
