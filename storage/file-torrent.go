package storage

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"

	g "github.com/anacrolix/generics"
	"github.com/anacrolix/missinggo/v2"

	"github.com/anacrolix/torrent/metainfo"
	"github.com/anacrolix/torrent/segments"
)

const releasedMarkerHeader = "anacrolix-torrent-released-v1\n"

type fileTorrentImpl struct {
	info              *metainfo.Info
	files             []fileExtra
	metainfoFileInfos []metainfo.FileInfo
	segmentLocater    segments.Index
	infoHash          metainfo.Hash
	io                fileIo
	checkpoint        *torrentCheckpointBuffer
	// Save memory by pointing to the other data.
	client *fileClientImpl
}

func (me *fileTorrentImpl) logger() *slog.Logger {
	return me.client.opts.Logger
}

func (me *fileTorrentImpl) pieceCompletion() PieceCompletion {
	return me.client.opts.PieceCompletion
}

func (me *fileTorrentImpl) pieceCompletionKey(p int) metainfo.PieceKey {
	return metainfo.PieceKey{
		InfoHash: me.infoHash,
		Index:    p,
	}
}

func (me *fileTorrentImpl) setPieceCompletion(p int, complete g.Option[bool]) error {
	return me.pieceCompletion().Set(me.pieceCompletionKey(p), complete)
}

func (me *fileTorrentImpl) validateFileIndex(fileIndex int) error {
	if fileIndex < 0 || fileIndex >= len(me.files) {
		return fmt.Errorf("file index %d out of range", fileIndex)
	}
	return nil
}

func (me *fileTorrentImpl) closeFileWriter(fileIndex int) error {
	if err := me.validateFileIndex(fileIndex); err != nil {
		return err
	}
	if me.isPadding(fileIndex) {
		return nil
	}
	f := me.file(fileIndex)
	f.mu.Lock()
	defer f.mu.Unlock()
	err := me.io.closeWriter(f.safeOsPath)
	if me.partFiles() {
		err = errors.Join(err, me.io.closeWriter(f.partFilePath()))
	}
	return err
}

func (me *fileTorrentImpl) markFileReleased(fileIndex int) error {
	if err := me.validateFileIndex(fileIndex); err != nil {
		return err
	}
	f := me.file(fileIndex)
	if me.isPadding(fileIndex) {
		f.mu.Lock()
		f.released = true
		f.mu.Unlock()
		return nil
	}
	if me.checkpoint != nil {
		if err := me.checkpoint.checkpoint(); err != nil {
			return fmt.Errorf("checkpointing before releasing file: %w", err)
		}
	}
	f.mu.Lock()
	if f.released {
		f.mu.Unlock()
		return me.validateReleasedBoundaryPieces(fileIndex, f)
	}
	if f.length() == 0 {
		if fi, statErr := os.Stat(f.safeOsPath); statErr == nil && fi.Size() != 0 {
			f.mu.Unlock()
			return fmt.Errorf("refusing to remove non-empty file %q for zero-length torrent entry", f.safeOsPath)
		}
	}
	// Close any cached writer handle before reading boundary pieces and unlinking, so
	// no write descriptor stays attached to the inode (critical when the caller hardlinks
	// the file before Release).
	closeErr := me.io.closeWriter(f.safeOsPath)
	if me.partFiles() {
		closeErr = errors.Join(closeErr, me.io.closeWriter(f.partFilePath()))
	}
	if closeErr != nil {
		f.mu.Unlock()
		return fmt.Errorf("closing writer before releasing file: %w", closeErr)
	}
	var createdPaths []string
	rollbackCreated := func() error {
		var cleanupErr error
		for i := len(createdPaths) - 1; i >= 0; i-- {
			cleanupErr = errors.Join(cleanupErr, me.removeFilePath(createdPaths[i]))
		}
		return cleanupErr
	}
	if f.length() > 0 {
		boundaryPaths, err := me.writeReleasedBoundaryPieces(fileIndex, f)
		createdPaths = append(createdPaths, boundaryPaths...)
		if err != nil {
			cleanupErr := rollbackCreated()
			f.mu.Unlock()
			return errors.Join(err, cleanupErr)
		}
	}
	markerPath, err := me.writeReleasedFileMarker(fileIndex, f)
	if err != nil {
		cleanupErr := rollbackCreated()
		f.mu.Unlock()
		return errors.Join(err, cleanupErr)
	}
	createdPaths = append(createdPaths, markerPath)
	if err := me.removeFileStorage(f); err != nil {
		cleanupErr := rollbackCreated()
		f.mu.Unlock()
		return errors.Join(err, cleanupErr)
	}
	f.released = true
	f.mu.Unlock()
	if f.length() > 0 {
		for pieceIndex := f.beginPieceIndex(); pieceIndex < f.endPieceIndex(); pieceIndex++ {
			if err := me.setPieceCompletion(pieceIndex, g.Some(true)); err != nil {
				return fmt.Errorf("setting released file piece %d complete: %w", pieceIndex, err)
			}
		}
	}
	return nil
}

func (me *fileTorrentImpl) markFileDiscarded(fileIndex int) error {
	if err := me.validateFileIndex(fileIndex); err != nil {
		return err
	}
	f := me.file(fileIndex)
	if me.isPadding(fileIndex) {
		f.mu.Lock()
		f.released = false
		f.mu.Unlock()
		return nil
	}
	f.mu.Lock()
	if f.length() == 0 {
		if fi, statErr := os.Stat(f.safeOsPath); statErr == nil && fi.Size() != 0 {
			f.mu.Unlock()
			return fmt.Errorf("refusing to remove non-empty file %q for zero-length torrent entry", f.safeOsPath)
		}
	}
	ownedMarker, _ := me.ownsReleasedFileMarker(fileIndex, f)
	f.released = false
	err := me.removeFileStorage(f)
	if ownedMarker {
		err = errors.Join(err, me.removeReleasedFileStorage(fileIndex, f))
	}
	f.mu.Unlock()
	if err != nil {
		return fmt.Errorf("discarding file storage: %w", err)
	}
	if f.length() > 0 {
		for pieceIndex := f.beginPieceIndex(); pieceIndex < f.endPieceIndex(); pieceIndex++ {
			if err := me.setPieceCompletion(pieceIndex, g.Some(false)); err != nil {
				return fmt.Errorf("setting discarded file piece %d incomplete: %w", pieceIndex, err)
			}
		}
	}
	return nil
}

func (me *fileTorrentImpl) fileState(fileIndex int) (FileState, error) {
	if err := me.validateFileIndex(fileIndex); err != nil {
		return FileState{}, err
	}
	f := me.file(fileIndex)
	f.mu.RLock()
	defer f.mu.RUnlock()
	return FileState{
		Released: f.released,
	}, nil
}

func (me *fileTorrentImpl) releasedMarkerContent(fileIndex int) []byte {
	return []byte(fmt.Sprintf("%s%s\n%d\n", releasedMarkerHeader, me.infoHash.HexString(), fileIndex))
}

// ownsReleasedFileMarker reports whether f.releasedFilePath() exists and carries
// this torrent + fileIndex's ownership header. Unrelated files (or markers from
// another torrent/file) return owned=false so they are never deleted or trusted
// for completion.
func (me *fileTorrentImpl) ownsReleasedFileMarker(fileIndex int, f file) (owned bool, exists bool) {
	p := f.releasedFilePath()
	fi, err := os.Lstat(p)
	if err != nil {
		return false, !errors.Is(err, fs.ErrNotExist)
	}
	if !fi.Mode().IsRegular() {
		return false, true
	}
	want := me.releasedMarkerContent(fileIndex)
	if fi.Size() != int64(len(want)) {
		return false, true
	}
	fp, err := os.Open(p)
	if err != nil {
		return false, true
	}
	defer fp.Close()
	got, err := io.ReadAll(io.LimitReader(fp, int64(len(want))+1))
	if err != nil {
		return false, true
	}
	return bytes.Equal(got, want), true
}

// isTorrentPayloadPath reports whether targetPath matches any file's payload or
// .part path in this torrent, preventing release artifacts from colliding with
// legitimate sibling torrent files (e.g. a sibling literally named "a.bin.released").
func (me *fileTorrentImpl) isTorrentPayloadPath(targetPath string) bool {
	cleaned := filepath.Clean(targetPath)
	for i := range me.files {
		if me.isPadding(i) {
			continue
		}
		sf := me.file(i)
		if filepath.Clean(sf.safeOsPath) == cleaned {
			return true
		}
		if me.partFiles() && filepath.Clean(sf.partFilePath()) == cleaned {
			return true
		}
	}
	return false
}

func (me *fileTorrentImpl) writeReleasedFileMarker(fileIndex int, f file) (string, error) {
	modes := me.client.opts.modes()
	outPath := f.releasedFilePath()
	if me.isTorrentPayloadPath(outPath) {
		return "", fmt.Errorf("released file marker %q collides with torrent payload path: %w", outPath, fs.ErrExist)
	}
	if err := os.MkdirAll(filepath.Dir(outPath), modes.dir); err != nil {
		return "", err
	}
	marker, err := os.OpenFile(outPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, modes.file)
	if err != nil {
		return "", err
	}
	content := me.releasedMarkerContent(fileIndex)
	if _, err := marker.Write(content); err != nil {
		_ = marker.Close()
		_ = os.Remove(outPath)
		return "", err
	}
	if err := marker.Close(); err != nil {
		_ = os.Remove(outPath)
		return "", err
	}
	return outPath, nil
}

// fileBoundaryPieceIndices returns the at most two piece indices (first and last)
// where a contiguous file can overlap neighboring files.
func (me *fileTorrentImpl) fileBoundaryPieceIndices(f file) []int {
	if f.length() == 0 {
		return nil
	}
	begin, end := f.beginPieceIndex(), f.endPieceIndex()
	if begin >= end {
		return nil
	}
	last := end - 1
	if last == begin {
		return []int{begin}
	}
	return []int{begin, last}
}

func (me *fileTorrentImpl) removeReleasedFileStorage(fileIndex int, f file) error {
	var err error
	if !me.isTorrentPayloadPath(f.releasedFilePath()) {
		err = errors.Join(err, me.removeFilePath(f.releasedFilePath()))
	}
	for _, pieceIndex := range me.fileBoundaryPieceIndices(f) {
		if _, ok := me.fileExtentInBoundaryPiece(fileIndex, pieceIndex); !ok {
			continue
		}
		p := f.releasedPiecePath(pieceIndex)
		if me.isTorrentPayloadPath(p) {
			continue
		}
		err = errors.Join(err, me.removeFilePath(p))
	}
	return err
}

func (me *fileTorrentImpl) removeFileStorage(f file) (err error) {
	err = me.removeFilePath(f.safeOsPath)
	if me.partFiles() {
		err = errors.Join(err, me.removeFilePath(f.partFilePath()))
	}
	if err != nil {
		return fmt.Errorf("removing released file storage: %w", err)
	}
	return nil
}

func (me *fileTorrentImpl) removeFilePath(path string) error {
	err := me.io.remove(path)
	if err == nil || errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if errors.Is(err, fs.ErrPermission) && !me.client.opts.modes().keep {
		if chmodErr := os.Chmod(path, me.client.opts.modes().file); chmodErr != nil {
			return fmt.Errorf("preparing %q for removal: %w", path, chmodErr)
		}
		err = me.io.remove(path)
		if err == nil || errors.Is(err, fs.ErrNotExist) {
			return nil
		}
	}
	return fmt.Errorf("removing %q: %w", path, err)
}

func (me *fileTorrentImpl) writeReleasedBoundaryPieces(fileIndex int, f file) ([]string, error) {
	var created []string
	for _, pieceIndex := range me.fileBoundaryPieceIndices(f) {
		fileExtent, ok := me.fileExtentInBoundaryPiece(fileIndex, pieceIndex)
		if !ok {
			continue
		}
		outPath, err := me.writeReleasedBoundaryPiece(f, pieceIndex, fileExtent)
		if err != nil {
			return created, err
		}
		created = append(created, outPath)
	}
	return created, nil
}

func (me *fileTorrentImpl) validateReleasedBoundaryPieces(fileIndex int, f file) error {
	for _, pieceIndex := range me.fileBoundaryPieceIndices(f) {
		fileExtent, ok := me.fileExtentInBoundaryPiece(fileIndex, pieceIndex)
		if !ok {
			continue
		}
		fi, err := os.Stat(f.releasedPiecePath(pieceIndex))
		if err != nil {
			return fmt.Errorf("released file boundary piece %d for %q: %w", pieceIndex, f.safeOsPath, err)
		}
		if fi.Size() != fileExtent.Length {
			return fmt.Errorf(
				"released file boundary piece %d for %q has size %d, expected %d",
				pieceIndex,
				f.safeOsPath,
				fi.Size(),
				fileExtent.Length,
			)
		}
	}
	return nil
}

func (me *fileTorrentImpl) fileExtentInBoundaryPiece(fileIndex, pieceIndex int) (segments.Extent, bool) {
	fileExtent, ok, fileSegments := me.fileExtentInPieceWithSegmentCount(fileIndex, pieceIndex)
	return fileExtent, ok && fileSegments > 1
}

func (me *fileTorrentImpl) fileExtentInPiece(fileIndex, pieceIndex int) (segments.Extent, bool) {
	fileExtent, ok, _ := me.fileExtentInPieceWithSegmentCount(fileIndex, pieceIndex)
	return fileExtent, ok
}

func (me *fileTorrentImpl) fileExtentInPieceWithSegmentCount(
	fileIndex int,
	pieceIndex int,
) (fileExtent segments.Extent, foundFile bool, fileSegments int) {
	piece := me.info.Piece(pieceIndex)
	pieceExtent := segments.Extent{Start: piece.Offset(), Length: piece.Length()}
	for i, extent := range me.segmentLocater.LocateIter(pieceExtent) {
		if extent.Length == 0 || me.isPadding(i) {
			continue
		}
		fileSegments++
		if i == fileIndex {
			fileExtent = extent
			foundFile = true
		}
	}
	return
}

func (me *fileTorrentImpl) writeReleasedBoundaryPiece(f file, pieceIndex int, extent segments.Extent) (string, error) {
	modes := me.client.opts.modes()
	sourcePath := f.safeOsPath
	if me.partFiles() {
		if _, err := os.Stat(sourcePath); errors.Is(err, fs.ErrNotExist) {
			sourcePath = f.partFilePath()
		}
	}
	in, err := os.Open(sourcePath)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return "", fmt.Errorf("released file boundary source %q is missing: %w", sourcePath, err)
		}
		return "", fmt.Errorf("opening released file boundary source %q: %w", sourcePath, err)
	}
	defer in.Close()
	if _, err := in.Seek(extent.Start, io.SeekStart); err != nil {
		return "", fmt.Errorf("seeking released file boundary %q: %w", sourcePath, err)
	}
	outPath := f.releasedPiecePath(pieceIndex)
	if me.isTorrentPayloadPath(outPath) {
		return "", fmt.Errorf("released boundary fragment %q collides with torrent payload path: %w", outPath, fs.ErrExist)
	}
	outDir := filepath.Dir(outPath)
	if err := os.MkdirAll(outDir, modes.dir); err != nil {
		return "", err
	}
	// Create temp file with O_CREATE|O_EXCL and configured creation mode so OS
	// umask/default ACLs apply identically to payload files (NEW-04), then commit
	// via renameNoReplace so an existing unrelated file at outPath is never overwritten.
	tmp, tmpPath, err := openExclusiveTemp(outDir, ".released-boundary-", modes.file)
	if err != nil {
		return "", fmt.Errorf("creating temp released file boundary for %q: %w", outPath, err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = os.Remove(tmpPath)
		}
	}()
	written, copyErr := io.CopyN(tmp, in, extent.Length)
	closeErr := tmp.Close()
	if copyErr != nil {
		return "", fmt.Errorf("copying released file boundary %q: wrote %d/%d: %w", sourcePath, written, extent.Length, copyErr)
	}
	if closeErr != nil {
		return "", closeErr
	}
	if err := renameNoReplace(tmpPath, outPath); err != nil {
		return "", fmt.Errorf("committing released file boundary %q: %w", outPath, err)
	}
	committed = true
	return outPath, nil
}

func openExclusiveTemp(dir, prefix string, perm fs.FileMode) (*os.File, string, error) {
	var rnd [8]byte
	for range 32 {
		if _, err := rand.Read(rnd[:]); err != nil {
			return nil, "", err
		}
		p := filepath.Join(dir, prefix+hex.EncodeToString(rnd[:])+".tmp")
		f, err := os.OpenFile(p, os.O_RDWR|os.O_CREATE|os.O_EXCL, perm)
		if err == nil {
			return f, p, nil
		}
		if !errors.Is(err, fs.ErrExist) {
			return nil, "", err
		}
	}
	return nil, "", fmt.Errorf("exhausted temp filename attempts in %q", dir)
}

func (me *fileTorrentImpl) loadReleasedFileMarkers() {
	for i := range me.files {
		if me.isPadding(i) {
			continue
		}
		f := me.file(i)
		owned, exists := me.ownsReleasedFileMarker(i, f)
		if !exists {
			continue
		}
		if !owned {
			me.logger().Warn("ignoring unowned released file marker", "file", f.safeOsPath)
			continue
		}
		if err := me.validateReleasedBoundaryPieces(i, f); err != nil {
			me.logger().Warn("ignoring invalid owned released file marker", "file", f.safeOsPath, "err", err)
			// Only unlink the marker we proved we own; leave any potentially unowned
			// boundary files untouched.
			if rmErr := me.removeFilePath(f.releasedFilePath()); rmErr != nil {
				me.logger().Warn("error removing invalid owned released file marker", "file", f.safeOsPath, "err", rmErr)
			}
			continue
		}
		f.mu.Lock()
		f.released = true
		f.mu.Unlock()
	}
}

// Set piece completions based on whether all files in each piece are not .part files.
func (me *fileTorrentImpl) setCompletionFromPartFiles() error {
	notComplete := make([]bool, me.info.NumPieces())
	// Whether any of the piece is stored. File names say nothing about pieces that are all padding.
	stored := make([]bool, me.info.NumPieces())
	for fileIndex := range me.files {
		if me.isPadding(fileIndex) {
			continue
		}
		f := me.file(fileIndex)
		if f.length() > 0 {
			for pieceIndex := f.beginPieceIndex(); pieceIndex < f.endPieceIndex(); pieceIndex++ {
				stored[pieceIndex] = true
			}
		}
		f.mu.RLock()
		released := f.released
		f.mu.RUnlock()
		if released {
			continue
		}
		fi, err := os.Stat(f.safeOsPath)
		if err == nil {
			if fi.Size() == f.length() {
				continue
			}
			me.logger().Warn("file has unexpected size", "file", f.safeOsPath, "size", fi.Size(), "expected", f.length())
		} else if !errors.Is(err, fs.ErrNotExist) {
			me.logger().Warn("error checking file size", "err", err)
		}
		// Ensure all pieces associated with a file are not marked as complete (at most unknown).
		for pieceIndex := f.beginPieceIndex(); pieceIndex < f.endPieceIndex(); pieceIndex++ {
			notComplete[pieceIndex] = true
		}
	}
	for i, nc := range notComplete {
		if nc {
			c := me.getCompletion(i)
			if c.Complete {
				// The data might still be there, we just can't tell from the file names alone. Set
				// unknown rather than not-complete, so that verification of the data we do have
				// occurs naturally instead of it being discarded.
				err := me.setPieceCompletion(i, g.None[bool]())
				if err != nil {
					return fmt.Errorf("setting piece %v completion unknown: %w", i, err)
				}
			}
		} else if stored[i] {
			err := me.setPieceCompletion(i, g.Some(true))
			if err != nil {
				return fmt.Errorf("setting piece %v completion: %w", i, err)
			}
		}
	}
	return nil
}

func (me *fileTorrentImpl) partFiles() bool {
	return me.client.opts.partFiles()
}

func (me *fileTorrentImpl) pathForWrite(f *file) string {
	if me.partFiles() {
		return f.partFilePath()
	}
	return f.safeOsPath
}

func (me *fileTorrentImpl) getCompletion(piece int) Completion {
	cmpl, err := me.pieceCompletion().Get(metainfo.PieceKey{me.infoHash, piece})
	cmpl.Err = errors.Join(cmpl.Err, err)
	return cmpl
}

func (me *fileTorrentImpl) Piece(p metainfo.Piece) PieceImpl {
	// Create a view onto the file-based torrent storage.
	_io := fileTorrentImplIO{me}
	// Return the appropriate segments of this.
	return &filePieceImpl{
		me,
		p,
		missinggo.NewSectionWriter(_io, p.Offset(), p.Length()),
		io.NewSectionReader(_io, p.Offset(), p.Length()),
	}
}

func (me *fileTorrentImpl) Close() error {
	var err error
	if me.checkpoint != nil {
		err = errors.Join(err, me.checkpoint.close())
	}
	err = errors.Join(err, me.io.Close())
	return err
}

func (me *fileTorrentImpl) CloseWriters() error {
	closedPaths, remaining, err := me.io.closeWriters()
	me.logger().Debug("closing writer cache after torrent completion", "count", len(closedPaths))
	for _, path := range closedPaths {
		me.logger().Debug("closed cached writer after torrent completion", "path", path)
	}
	me.logger().Debug(
		"writer cache close result after torrent completion",
		"closedCount",
		len(closedPaths),
		"remainingCount",
		remaining,
		"cleared",
		remaining == 0,
		"err",
		err,
	)
	return err
}

// Whether the file is a BEP 47 padding file. Padding files are never stored: they read as zeroes and
// writes to them are dropped. The torrent picks their paths and attributes, and same-length padding
// files may share a path (see checkTorrentFilePaths), so storing them would let one file's data
// overwrite another's, and reading them would expose whatever is already at the path.
func (me *fileTorrentImpl) isPadding(fileIndex int) bool {
	return isPaddingFile(&me.metainfoFileInfos[fileIndex])
}

func (me *fileTorrentImpl) file(index int) file {
	return file{
		Info:      me.info,
		FileInfo:  &me.metainfoFileInfos[index],
		fileExtra: &me.files[index],
	}
}

// Open file for reading.
func (me *fileTorrentImpl) openSharedFile(file file) (f sharableReader, err error) {
	file.mu.RLock()
	if file.released {
		file.mu.RUnlock()
		err = ErrFileReleased
		return
	}
	// Fine to open once under each name on a unix system. We could make the shared file keys more
	// constrained, but it shouldn't matter. TODO: Ensure at most one of the names exist.
	if me.partFiles() {
		f, err = me.io.openForSharedRead(file.partFilePath())
	}
	if err == nil && f == nil || errors.Is(err, fs.ErrNotExist) {
		f, err = me.io.openForSharedRead(file.safeOsPath)
	}
	file.mu.RUnlock()
	return
}

// Open file for reading. Not a shared handle if that matters.
func (me *fileTorrentImpl) openFile(file file) (f fileReader, err error) {
	file.mu.RLock()
	if file.released {
		file.mu.RUnlock()
		err = ErrFileReleased
		return
	}
	// Fine to open once under each name on a unix system. We could make the shared file keys more
	// constrained, but it shouldn't matter. TODO: Ensure at most one of the names exist.
	if me.partFiles() {
		f, err = me.io.openForRead(file.partFilePath())
	}
	if err == nil && f == nil || errors.Is(err, fs.ErrNotExist) {
		f, err = me.io.openForRead(file.safeOsPath)
	}
	file.mu.RUnlock()
	return
}

func (me *fileTorrentImpl) openForWrite(file file) (_ fileWriter, err error) {
	file.mu.RLock()
	defer file.mu.RUnlock()
	return me.openForWriteLocked(file)
}

// Caller must hold file.mu.RLock() (or Lock()).
func (me *fileTorrentImpl) openForWriteLocked(file file) (_ fileWriter, err error) {
	// It might be possible to have a writable handle shared files cache if we need it.
	me.logger().Debug("openForWrite", "file.safeOsPath", file.safeOsPath)
	if file.released {
		return nil, ErrFileReleased
	}
	path := me.pathForWrite(&file)
	return me.io.openForWrite(path, file.FileInfo.Length)
}
