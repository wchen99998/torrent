package stream

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/anacrolix/torrent"
)

const defaultStallCheckInterval = 500 * time.Millisecond

// FileLease is a completed torrent file handed to a consumer.
type FileLease struct {
	File        *torrent.File
	Index       int
	Path        string
	DisplayPath string
	Length      int64
	Reader      io.ReadCloser

	mu        sync.Mutex
	finalized bool
	released  bool
	discarded bool
	retained  bool

	doneMu sync.Mutex
	done   chan struct{}
}

func (l *FileLease) doneChan() chan struct{} {
	l.doneMu.Lock()
	if l.done == nil {
		l.done = make(chan struct{})
	}
	ch := l.done
	l.doneMu.Unlock()
	return ch
}

// limitedReadCloser serializes Read against Close and cancels the underlying
// torrent.Reader context before closing, so concurrent cancellation/Retain can
// never race an asynchronous consumer inside Read.
type limitedReadCloser struct {
	mu       sync.Mutex
	reader   io.Reader
	closer   io.Closer
	cancel   context.CancelFunc
	closed   bool
	closeErr error
}

// Release finalizes a completed file that has been handed off to the caller.
func (l *FileLease) Release(ctx context.Context) error {
	return l.finalize(ctx, false)
}

// Discard finalizes a completed file without preserving completion.
func (l *FileLease) Discard(ctx context.Context) error {
	return l.finalize(ctx, true)
}

// Retain finalizes the lease without releasing or discarding the underlying
// storage file (leaving verified bytes intact on disk with no .released marker).
// Use this on shutdown cancellation or transient downstream errors when the
// completed file should remain available for a future run.
func (l *FileLease) Retain() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.finalized {
		return nil
	}
	var closeErr error
	if l.Reader != nil {
		closeErr = l.Reader.Close()
	}
	l.finalized = true
	l.retained = true
	close(l.doneChan())
	return closeErr
}

func (l *FileLease) wasFinalized() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.finalized
}

// Finalized reports whether Release, Discard, or Retain has completed successfully.
func (l *FileLease) Finalized() bool {
	return l.wasFinalized()
}

// Released reports whether Release has completed successfully.
func (l *FileLease) Released() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.released
}

// Discarded reports whether Discard has completed successfully.
func (l *FileLease) Discarded() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.discarded
}

// Retained reports whether Retain has completed successfully.
func (l *FileLease) Retained() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.retained
}

// WaitFinalized blocks until Release, Discard, or Retain completes or ctx is cancelled.
// If finalization completed concurrently with ctx cancellation, it returns nil.
func (l *FileLease) WaitFinalized(ctx context.Context) error {
	return l.waitFinalized(ctx)
}

func (l *FileLease) finalize(ctx context.Context, discard bool) error {
	if ctx == nil {
		ctx = context.Background()
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.finalized {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	// Decouple reader close errors from storage release/discard so a cached
	// close error can never wedge finalization.
	var closeErr error
	if l.Reader != nil {
		closeErr = l.Reader.Close()
	}
	var storageErr error
	if discard {
		storageErr = l.File.DiscardStorage()
	} else {
		storageErr = l.File.ReleaseStorage()
	}
	if storageErr != nil {
		return errors.Join(closeErr, storageErr)
	}
	l.finalized = true
	l.released = !discard
	l.discarded = discard
	close(l.doneChan())
	return closeErr
}

func (l *FileLease) waitFinalized(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	done := l.doneChan()
	select {
	case <-done:
		return nil
	default:
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		// Prefer a successful finalization that raced with cancellation without
		// acquiring l.mu (which may be held by slow storage I/O in Release/Discard).
		select {
		case <-done:
			return nil
		default:
			return ctx.Err()
		}
	}
}

// FileSelectionController lets callers change the file set used by Files while
// it is running. A nil selection means all files; an empty non-nil selection
// means no files.
type FileSelectionController struct {
	mu      sync.Mutex
	indexes []int
	changed chan struct{}
	closed  bool
}

func NewFileSelectionController(indexes []int) *FileSelectionController {
	return &FileSelectionController{
		indexes: cloneFileIndexes(indexes),
		changed: make(chan struct{}),
	}
}

func (c *FileSelectionController) SetSelectedFileIndexes(indexes []int) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return errors.New("file selection controller is closed")
	}
	c.indexes = cloneFileIndexes(indexes)
	c.notifyLocked()
	return nil
}

func (c *FileSelectionController) SelectedFileIndexes() []int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return cloneFileIndexes(c.indexes)
}

func (c *FileSelectionController) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return
	}
	c.closed = true
	c.notifyLocked()
}

func (c *FileSelectionController) snapshot() ([]int, bool, <-chan struct{}) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.changed == nil {
		c.changed = make(chan struct{})
	}
	return cloneFileIndexes(c.indexes), c.closed, c.changed
}

// contains reports whether fileIndex is currently selected by the controller.
func (c *FileSelectionController) contains(fileIndex int) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.indexes == nil {
		return true
	}
	return slices.Contains(c.indexes, fileIndex)
}

func (c *FileSelectionController) notifyLocked() {
	if c.changed == nil {
		c.changed = make(chan struct{})
	}
	close(c.changed)
	if !c.closed {
		c.changed = make(chan struct{})
	}
}

func cloneFileIndexes(indexes []int) []int {
	return slices.Clone(indexes)
}

type FilesOptions struct {
	// FileIndexes selects zero-based torrent file indexes. Nil means all
	// files; an empty non-nil slice means none.
	FileIndexes []int
	// Selection allows FileIndexes to be changed while Files is running. When
	// set, FileIndexes is ignored and Files runs until the context is cancelled,
	// the controller is closed, or an error occurs.
	Selection *FileSelectionController
	// MaxActive limits how many selected files are requested at once. Values
	// <=0 request all selected files at once.
	MaxActive int
	// Readahead overrides the Reader default when non-zero.
	Readahead int64
	// RequireExplicitRelease makes Files wait for the handler to call Release
	// or Discard when the handler returns nil without finalizing the lease.
	// While waiting, the lease still counts against MaxActive.
	RequireExplicitRelease bool
	// WaitAdmit optionally gates activating a file for download (e.g., to
	// enforce storage budget backpressure). If non-nil, it is called before
	// raising the file's piece priority, and the returned release callback (if
	// non-nil) is invoked when the file finishes or is rotated/cancelled.
	WaitAdmit func(ctx context.Context, f *torrent.File) (release func(), err error)
	// StallCheckInterval controls how often the scheduler checks whether a
	// downloading slot is blocked on unavailable pieces while another selected
	// file has available pieces. Defaults to 500ms when <= 0.
	StallCheckInterval time.Duration
}

// Files downloads selected files, waits for each to complete, hands it to h,
// and releases storage if h returns nil without explicitly finalizing the lease
// (unless RequireExplicitRelease is set). On any handler error or panic, unfinalized
// leases are Retained rather than Released, and sibling workers are cancelled.
func Files(
	ctx context.Context,
	t *torrent.Torrent,
	opts FilesOptions,
	h func(context.Context, *FileLease) error,
) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if h == nil {
		return errors.New("nil file handler")
	}
	if _, err := t.WaitInfo(ctx); err != nil {
		return err
	}
	if opts.Selection == nil {
		selectedFiles, err := selectFiles(t.Files(), opts.FileIndexes)
		if err != nil || len(selectedFiles) == 0 {
			return err
		}
		return runFilesScheduler(ctx, t, opts, selectedFiles, nil, h)
	}
	return runFilesScheduler(ctx, t, opts, nil, opts.Selection, h)
}

type activeFileRun struct {
	file      *torrent.File
	cancel    context.CancelFunc
	admitted  atomic.Bool
	inHandler atomic.Bool
	rotated   atomic.Bool
	canceled  atomic.Bool
}

type selectedFileResult struct {
	index     int
	err       error
	completed bool
	retained  bool
}

func runFilesScheduler(
	ctx context.Context,
	t *torrent.Torrent,
	opts FilesOptions,
	staticFiles []*torrent.File,
	selection *FileSelectionController,
	h func(context.Context, *FileLease) error,
) error {
	allFiles := t.Files()
	maxActive := opts.MaxActive
	if maxActive <= 0 || maxActive > len(allFiles) {
		maxActive = len(allFiles)
	}
	stallInterval := opts.StallCheckInterval
	if stallInterval <= 0 {
		stallInterval = defaultStallCheckInterval
	}

	// Precompute static selection map once (avoids O(N^2) rebuilds on large static torrents).
	var staticSelected map[int]*torrent.File
	if selection == nil {
		staticSelected = make(map[int]*torrent.File, len(staticFiles))
		for _, f := range staticFiles {
			staticSelected[f.Index()] = f
		}
	}

	// runCtx cancels ALL workers (both WaitVerifiedComplete and in-flight
	// handlers/waitFinalized) on parent cancellation or any fatal sibling error.
	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()

	active := make(map[int]*activeFileRun)
	activeOrder := make([]int, 0, maxActive)
	finished := make(map[int]struct{})
	retained := make(map[int]struct{})
	deferred := make(map[int]int)
	deferSeq := 0
	staticCursor := 0
	results := make(chan selectedFileResult, max(1, len(allFiles)))
	rebalanceCh := make(chan struct{}, 1)
	handoffCh := make(chan handoffRequest)
	notifyRebalance := func() {
		select {
		case rebalanceCh <- struct{}{}:
		default:
		}
	}
	ctxDone := ctx.Done()
	var resultErr error
	var stopErr error

	stallTicker := time.NewTicker(stallInterval)
	defer stallTicker.Stop()

	// Scheduler is the sole writer of File priorities, eliminating competing
	// priority races between worker exit/admission and rebalancing.
	rebalancePriorities := func() {
		leadAssigned := false
		for _, idx := range activeOrder {
			run, ok := active[idx]
			if !ok || !run.admitted.Load() || run.inHandler.Load() || run.rotated.Load() || run.canceled.Load() {
				continue
			}
			if !leadAssigned {
				run.file.SetPriority(torrent.PiecePriorityHigh)
				leadAssigned = true
			} else {
				run.file.SetPriority(torrent.PiecePriorityNormal)
			}
		}
	}

	cancelRunEntry := func(run *activeFileRun) {
		if run.canceled.Swap(true) {
			return
		}
		run.cancel()
		if !run.inHandler.Load() {
			run.file.SetPriority(torrent.PiecePriorityNone)
		}
	}

	removeActiveOrder := func(idx int) {
		for i, v := range activeOrder {
			if v == idx {
				activeOrder = append(activeOrder[:i], activeOrder[i+1:]...)
				return
			}
		}
	}

	for {
		var (
			selected       map[int]*torrent.File
			candidateFiles []*torrent.File
			closed         bool
			changed        <-chan struct{}
		)
		if selection != nil {
			var indexes []int
			indexes, closed, changed = selection.snapshot()
			var err error
			selected, err = selectedFileSet(allFiles, indexes)
			if err != nil && stopErr == nil {
				stopErr = err
				cancelRun()
			}
			candidateFiles = allFiles
		} else {
			selected = staticSelected
			candidateFiles = staticFiles
			closed = true
		}

		if stopErr == nil && runCtx.Err() != nil {
			stopErr = runCtx.Err()
		}

		if stopErr == nil {
			for index := range retained {
				if _, ok := selected[index]; !ok {
					delete(retained, index)
				}
			}
			for index, run := range active {
				if _, ok := selected[index]; !ok {
					cancelRunEntry(run)
				}
			}

			if need := maxActive - len(active); need > 0 {
				var chosen []*torrent.File
				if selection == nil && len(deferred) == 0 {
					chosen, staticCursor = pickStaticCandidates(staticFiles, staticCursor, need, finished, retained, active)
				} else {
					chosen = pickBestCandidates(candidateFiles, selected, need, finished, retained, active, deferred)
				}
				var toLaunch []*activeFileRun
				var waitCtxs []context.Context
				for _, f := range chosen {
					if runCtx.Err() != nil {
						break
					}
					waitCtx, cancelWait := context.WithCancel(runCtx)
					run := &activeFileRun{file: f, cancel: cancelWait}
					if opts.WaitAdmit == nil {
						run.admitted.Store(true)
					}
					active[f.Index()] = run
					activeOrder = append(activeOrder, f.Index())
					toLaunch = append(toLaunch, run)
					waitCtxs = append(waitCtxs, waitCtx)
				}
				// Apply priorities BEFORE launching workers so newly admitted files
				// already carry their intended priority when WaitVerifiedComplete / handler runs.
				rebalancePriorities()
				for i, run := range toLaunch {
					go runSelectedFile(waitCtxs[i], runCtx, run, opts, h, notifyRebalance, handoffCh, results)
				}
			} else {
				rebalancePriorities()
			}
		} else {
			cancelRun()
			for _, run := range active {
				cancelRunEntry(run)
			}
		}

		if stopErr != nil && len(active) == 0 {
			return errors.Join(resultErr, stopErr)
		}
		if closed && len(active) == 0 {
			return resultErr
		}
		if closed {
			changed = nil
		}

		var stallCh <-chan time.Time
		if stopErr == nil && hasStallRotationOpportunity(candidateFiles, selected, finished, retained, active, activeOrder, maxActive) {
			stallCh = stallTicker.C
		}

		select {
		case <-ctxDone:
			ctxDone = nil
			if stopErr == nil {
				stopErr = ctx.Err()
			}
			cancelRun()
			for _, run := range active {
				cancelRunEntry(run)
			}
		case <-changed:
		case <-rebalanceCh:
			if stopErr == nil {
				rebalancePriorities()
			}
		case req := <-handoffCh:
			torrentClosed := false
			select {
			case <-t.Closed():
				torrentClosed = true
			default:
			}
			stillSelected := true
			if selection != nil {
				stillSelected = selection.contains(req.run.file.Index())
			}
			allowed := !torrentClosed &&
				stillSelected &&
				stopErr == nil &&
				runCtx.Err() == nil &&
				!req.run.canceled.Load() &&
				!req.run.rotated.Load() &&
				active[req.run.file.Index()] == req.run
			if allowed {
				// Atomically transition to inHandler and clear scheduler download
				// priority BEFORE allowing handler execution so lease.Discard()
				// cannot immediately re-request pieces and cancel/rebalance cannot
				// race handler entry (A-06, A-13).
				req.run.inHandler.Store(true)
				req.run.file.SetPriority(torrent.PiecePriorityNone)
				rebalancePriorities()
			}
			req.reply <- allowed
		case <-stallCh:
			if hasProgressableWaitingFile(candidateFiles, selected, finished, retained, active) {
				if victimIdx, ok := findStalledDownloadingSlot(active, activeOrder); ok {
					victim := active[victimIdx]
					deferSeq++
					deferred[victimIdx] = deferSeq
					victim.rotated.Store(true)
					cancelRunEntry(victim)
				}
			}
		case result := <-results:
			if run, ok := active[result.index]; ok {
				run.cancel()
				run.file.SetPriority(torrent.PiecePriorityNone)
			}
			delete(active, result.index)
			removeActiveOrder(result.index)
			if result.completed {
				finished[result.index] = struct{}{}
				delete(deferred, result.index)
			} else if result.retained {
				retained[result.index] = struct{}{}
				delete(deferred, result.index)
			}
			if result.err != nil {
				resultErr = errors.Join(resultErr, result.err)
				if stopErr == nil {
					stopErr = result.err
					cancelRun()
				}
			}
			if stopErr == nil {
				rebalancePriorities()
			}
		}
	}
}

// hasStallRotationOpportunity enables the stall ticker when an admitted downloading
// slot could be blocking either an unstarted selected file (window full) or an
// unadmitted active worker blocked in WaitAdmit.
func hasStallRotationOpportunity(
	files []*torrent.File,
	selected map[int]*torrent.File,
	finished map[int]struct{},
	retained map[int]struct{},
	active map[int]*activeFileRun,
	order []int,
	maxActive int,
) bool {
	hasAdmittedDownloader := false
	hasUnadmitted := false
	for _, idx := range order {
		run, ok := active[idx]
		if !ok || run.canceled.Load() || run.rotated.Load() || run.inHandler.Load() {
			continue
		}
		if run.admitted.Load() {
			hasAdmittedDownloader = true
		} else {
			hasUnadmitted = true
		}
	}
	if !hasAdmittedDownloader {
		return false
	}
	if hasUnadmitted {
		return true
	}
	if len(active) < maxActive {
		return false
	}
	return hasWaitingSelectedFile(files, selected, finished, retained, active)
}

func hasWaitingSelectedFile(
	files []*torrent.File,
	selected map[int]*torrent.File,
	finished map[int]struct{},
	retained map[int]struct{},
	active map[int]*activeFileRun,
) bool {
	for _, f := range files {
		idx := f.Index()
		if _, ok := selected[idx]; !ok {
			continue
		}
		if _, ok := finished[idx]; ok {
			continue
		}
		if _, ok := retained[idx]; ok {
			continue
		}
		if run, ok := active[idx]; ok {
			if !run.admitted.Load() && !run.canceled.Load() {
				return true
			}
			continue
		}
		return true
	}
	return false
}

func hasProgressableWaitingFile(
	files []*torrent.File,
	selected map[int]*torrent.File,
	finished map[int]struct{},
	retained map[int]struct{},
	active map[int]*activeFileRun,
) bool {
	for _, f := range files {
		idx := f.Index()
		if _, ok := selected[idx]; !ok {
			continue
		}
		if _, ok := finished[idx]; ok {
			continue
		}
		if _, ok := retained[idx]; ok {
			continue
		}
		if run, ok := active[idx]; ok {
			if run.admitted.Load() || run.canceled.Load() {
				continue
			}
		}
		missing, available := f.MissingPiecesAvailability()
		if missing == 0 || available == missing {
			return true
		}
	}
	return false
}

func findStalledDownloadingSlot(active map[int]*activeFileRun, order []int) (int, bool) {
	for _, idx := range order {
		run, ok := active[idx]
		if !ok || !run.admitted.Load() || run.inHandler.Load() || run.rotated.Load() || run.canceled.Load() {
			continue
		}
		missing, available := run.file.MissingPiecesAvailability()
		if missing > 0 && available < missing {
			return idx, true
		}
	}
	return 0, false
}

// pickStaticCandidates advances from cursor in O(1) amortized when no files are
// deferred, falling back to a single scan only when the lead candidate is blocked
// on unavailable pieces so already-complete/available files still overtake it.
func pickStaticCandidates(
	files []*torrent.File,
	cursor int,
	need int,
	finished map[int]struct{},
	retained map[int]struct{},
	active map[int]*activeFileRun,
) ([]*torrent.File, int) {
	for cursor < len(files) {
		idx := files[cursor].Index()
		_, isFin := finished[idx]
		_, isRet := retained[idx]
		if !isFin && !isRet {
			break
		}
		cursor++
	}
	chosen := make([]*torrent.File, 0, need)
	blockedSeen := false
	for i := cursor; i < len(files) && len(chosen) < need; i++ {
		f := files[i]
		idx := f.Index()
		if _, ok := finished[idx]; ok {
			continue
		}
		if _, ok := retained[idx]; ok {
			continue
		}
		if _, ok := active[idx]; ok {
			continue
		}
		missing, available := f.MissingPiecesAvailability()
		if missing == 0 || available == missing {
			chosen = append(chosen, f)
		} else {
			blockedSeen = true
		}
	}
	if len(chosen) < need && blockedSeen {
		picked := make(map[int]struct{}, len(chosen))
		for _, f := range chosen {
			picked[f.Index()] = struct{}{}
		}
		for i := cursor; i < len(files) && len(chosen) < need; i++ {
			f := files[i]
			idx := f.Index()
			if _, ok := picked[idx]; ok {
				continue
			}
			if _, ok := finished[idx]; ok {
				continue
			}
			if _, ok := retained[idx]; ok {
				continue
			}
			if _, ok := active[idx]; ok {
				continue
			}
			chosen = append(chosen, f)
		}
	}
	return chosen, cursor
}

type rankedCandidate struct {
	file     *torrent.File
	tier     int
	deferOrd int
	index    int
}

func candidateBetter(a, b rankedCandidate) bool {
	if a.tier != b.tier {
		return a.tier < b.tier
	}
	if a.deferOrd != b.deferOrd {
		return a.deferOrd < b.deferOrd
	}
	return a.index < b.index
}

// pickBestCandidates selects up to need eligible waiting files in a single scan
// using a single MissingPiecesAvailability call per file (no full O(N log N) sort).
func pickBestCandidates(
	files []*torrent.File,
	selected map[int]*torrent.File,
	need int,
	finished map[int]struct{},
	retained map[int]struct{},
	active map[int]*activeFileRun,
	deferred map[int]int,
) []*torrent.File {
	best := make([]rankedCandidate, 0, need+1)
	for _, f := range files {
		idx := f.Index()
		if _, ok := selected[idx]; !ok {
			continue
		}
		if _, ok := finished[idx]; ok {
			continue
		}
		if _, ok := retained[idx]; ok {
			continue
		}
		if _, ok := active[idx]; ok {
			continue
		}
		deferOrd, isDeferred := deferred[idx]
		missing, available := f.MissingPiecesAvailability()
		var tier int
		switch {
		case missing == 0:
			tier = 0
		case !isDeferred && available == missing:
			tier = 1
		case isDeferred && available == missing:
			tier = 2
		case !isDeferred:
			tier = 3
		default:
			tier = 4
		}
		cand := rankedCandidate{
			file:     f,
			tier:     tier,
			deferOrd: deferOrd,
			index:    idx,
		}
		pos := len(best)
		for pos > 0 && candidateBetter(cand, best[pos-1]) {
			pos--
		}
		if pos < need {
			if len(best) < need {
				best = append(best, cand)
			}
			copy(best[pos+1:], best[pos:])
			best[pos] = cand
		}
	}
	out := make([]*torrent.File, len(best))
	for i, c := range best {
		out[i] = c.file
	}
	return out
}

type handoffRequest struct {
	run   *activeFileRun
	reply chan bool
}

func runSelectedFile(
	waitCtx context.Context,
	handlerCtx context.Context,
	run *activeFileRun,
	opts FilesOptions,
	h func(context.Context, *FileLease) error,
	notifyRebalance func(),
	handoffCh chan<- handoffRequest,
	results chan<- selectedFileResult,
) {
	f := run.file
	res := selectedFileResult{index: f.Index()}
	// Send result LAST (after releaseAdmit and outer panic recovery) so callers
	// and the scheduler observe admission release before launching next work.
	defer func() {
		run.cancel()
		results <- res
	}()
	// Outer panic containment guarantees no panic anywhere in the worker (including
	// CloseWriter, WaitVerifiedComplete, or lease setup) can escape and kill the process (A-08).
	defer func() {
		if r := recover(); r != nil {
			res.err = errors.Join(res.err, fmt.Errorf("stream worker panic (file %d): %v", f.Index(), r))
		}
	}()

	if opts.WaitAdmit != nil {
		releaseAdmit, err := callWaitAdmitSafe(waitCtx, f, opts.WaitAdmit)
		if releaseAdmit != nil {
			defer func() {
				if panicErr := callVoidSafe("WaitAdmit release", f.Index(), releaseAdmit); panicErr != nil {
					res.err = errors.Join(res.err, panicErr)
				}
			}()
		}
		if err != nil {
			// Suppress cancellation ONLY when this worker's own waitCtx was cancelled
			// (deselection/rotation) AND err actually reflects that cancellation while
			// handlerCtx remains live. Panics or storage errors always propagate (A-08).
			isWaitCancel := waitCtx.Err() != nil && handlerCtx.Err() == nil && errors.Is(err, waitCtx.Err())
			if !isWaitCancel {
				res.err = err
			}
			return
		}
		if waitCtx.Err() != nil {
			if handlerCtx.Err() != nil {
				res.err = handlerCtx.Err()
			}
			return
		}
		run.admitted.Store(true)
		notifyRebalance()
	}

	if err := f.WaitVerifiedComplete(waitCtx); err != nil {
		isWaitCancel := waitCtx.Err() != nil && handlerCtx.Err() == nil && errors.Is(err, waitCtx.Err())
		if !isWaitCancel {
			res.err = err
		}
		return
	}
	if waitCtx.Err() != nil || run.canceled.Load() {
		if handlerCtx.Err() != nil {
			res.err = handlerCtx.Err()
		}
		return
	}

	// Close cached storage write handle BEFORE requesting handler handoff;
	// recover panics and propagate any close failure (including errTorrentClosed) (A-06, A-08).
	if closeErr := callErrorSafe("CloseWriter", f.Index(), f.CloseWriter); closeErr != nil {
		isWaitCancel := waitCtx.Err() != nil && handlerCtx.Err() == nil && errors.Is(closeErr, waitCtx.Err())
		if !isWaitCancel {
			res.err = closeErr
		}
		return
	}
	if waitCtx.Err() != nil || run.canceled.Load() {
		if handlerCtx.Err() != nil {
			res.err = handlerCtx.Err()
		}
		return
	}

	// Synchronized scheduler-owned handoff: atomically verifies the run wasn't
	// canceled/deselected/rotated and drops download priority before handler runs (A-06, A-13).
	reply := make(chan bool, 1)
	select {
	case handoffCh <- handoffRequest{run: run, reply: reply}:
	case <-waitCtx.Done():
		if handlerCtx.Err() != nil {
			res.err = handlerCtx.Err()
		}
		return
	}
	if !<-reply {
		if handlerCtx.Err() != nil {
			res.err = handlerCtx.Err()
		}
		return
	}

	lease := newLease(handlerCtx, f, opts.Readahead)
	err, isRetained := invokeFileHandler(handlerCtx, lease, opts, h)
	res = selectedFileResult{
		index:     f.Index(),
		err:       err,
		completed: err == nil && !isRetained,
		retained:  isRetained,
	}
}

func invokeFileHandler(
	handlerCtx context.Context,
	lease *FileLease,
	opts FilesOptions,
	h func(context.Context, *FileLease) error,
) (err error, retained bool) {
	handlerErr := callHandlerSafe(handlerCtx, lease, h)
	var finalizeErr error
	if !lease.wasFinalized() {
		if handlerErr != nil {
			// Never destructively Release storage on a handler error or panic;
			// retain verified bytes for recovery/retry.
			finalizeErr = callErrorSafe("lease Retain", lease.Index, lease.Retain)
		} else if !opts.RequireExplicitRelease {
			finalizeErr = callErrorSafe("lease Release", lease.Index, func() error {
				return lease.Release(context.Background())
			})
		} else {
			finalizeErr = lease.waitFinalized(handlerCtx)
			if finalizeErr != nil && !lease.wasFinalized() {
				// Cleanly close the reader and finalize as retained on cancellation
				// so the reader does not leak in Torrent.readers.
				retainErr := callErrorSafe("lease Retain", lease.Index, lease.Retain)
				finalizeErr = errors.Join(finalizeErr, retainErr)
			}
		}
	}
	return errors.Join(handlerErr, finalizeErr), lease.Retained()
}

func callWaitAdmitSafe(
	ctx context.Context,
	f *torrent.File,
	fn func(context.Context, *torrent.File) (func(), error),
) (release func(), err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("stream WaitAdmit panic (file %d): %v", f.Index(), r)
		}
	}()
	return fn(ctx, f)
}

func callVoidSafe(label string, fileIndex int, fn func()) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("stream %s panic (file %d): %v", label, fileIndex, r)
		}
	}()
	fn()
	return nil
}

func callErrorSafe(label string, fileIndex int, fn func() error) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("stream %s panic (file %d): %v", label, fileIndex, r)
		}
	}()
	return fn()
}

func callHandlerSafe(
	ctx context.Context,
	lease *FileLease,
	h func(context.Context, *FileLease) error,
) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("stream file handler panic (file %d): %v", lease.Index, r)
		}
	}()
	return h(ctx, lease)
}

func newLease(ctx context.Context, f *torrent.File, readahead int64) *FileLease {
	readerCtx, cancelReader := context.WithCancel(ctx)
	r := f.NewReader()
	r.SetContext(readerCtx)
	if readahead != 0 {
		r.SetReadahead(readahead)
	}
	return &FileLease{
		File:        f,
		Index:       f.Index(),
		Path:        f.Path(),
		DisplayPath: f.DisplayPath(),
		Length:      f.Length(),
		Reader:      newLimitedReadCloserWithCancel(r, f.Length(), cancelReader),
		done:        make(chan struct{}),
	}
}

func newLimitedReadCloser(r io.ReadCloser, n int64) *limitedReadCloser {
	return newLimitedReadCloserWithCancel(r, n, nil)
}

func newLimitedReadCloserWithCancel(r io.ReadCloser, n int64, cancel context.CancelFunc) *limitedReadCloser {
	return &limitedReadCloser{
		reader: io.LimitReader(r, n),
		closer: r,
		cancel: cancel,
	}
}

func (r *limitedReadCloser) Read(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return 0, fs.ErrClosed
	}
	return r.reader.Read(p)
}

func (r *limitedReadCloser) Close() error {
	// Cancel the reader context BEFORE acquiring r.mu so any blocked Read wakes
	// immediately and releases r.mu before we close the underlying torrent.Reader.
	if r.cancel != nil {
		r.cancel()
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.closed {
		r.closed = true
		r.closeErr = r.closer.Close()
	}
	return r.closeErr
}

func selectedFileSet(files []*torrent.File, indexes []int) (map[int]*torrent.File, error) {
	selectedFiles, err := selectFiles(files, indexes)
	if err != nil {
		return nil, err
	}
	ret := make(map[int]*torrent.File, len(selectedFiles))
	for _, f := range selectedFiles {
		ret[f.Index()] = f
	}
	return ret, nil
}

func selectFiles(files []*torrent.File, indexes []int) ([]*torrent.File, error) {
	if indexes == nil {
		return append([]*torrent.File(nil), files...), nil
	}
	if len(indexes) == 0 {
		return nil, nil
	}
	want := make(map[int]struct{}, len(indexes))
	for _, index := range indexes {
		want[index] = struct{}{}
	}
	ret := make([]*torrent.File, 0, len(want))
	for _, f := range files {
		if _, ok := want[f.Index()]; ok {
			ret = append(ret, f)
			delete(want, f.Index())
		}
	}
	if len(want) != 0 {
		for index := range want {
			return nil, fmt.Errorf("file index %d not found", index)
		}
	}
	return ret, nil
}
