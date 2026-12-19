package storage

import (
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
	if f.length() > 0 {
		if err := me.writeReleasedBoundaryPieces(fileIndex, f); err != nil {
			f.mu.Unlock()
			return err
		}
	}
	if err := me.writeReleasedFileMarker(f); err != nil {
		f.mu.Unlock()
		return err
	}
	if err := me.removeFileStorage(f); err != nil {
		cleanupErr := me.removeReleasedFileStorage(f)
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
	f.released = false
	err := errors.Join(
		me.removeFileStorage(f),
		me.removeReleasedFileStorage(f),
	)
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

func (me *fileTorrentImpl) writeReleasedFileMarker(f file) error {
	modes := me.client.opts.modes()
	if err := os.MkdirAll(filepath.Dir(f.releasedFilePath()), modes.dir); err != nil {
		return err
	}
	marker, err := os.OpenFile(f.releasedFilePath(), os.O_CREATE|os.O_TRUNC|os.O_WRONLY, modes.file)
	if err != nil {
		return err
	}
	return marker.Close()
}

func (me *fileTorrentImpl) removeReleasedFileStorage(f file) error {
	var err error
	err = errors.Join(err, me.removeFilePath(f.releasedFilePath()))
	for pieceIndex := f.beginPieceIndex(); pieceIndex < f.endPieceIndex(); pieceIndex++ {
		err = errors.Join(err, me.removeFilePath(f.releasedPiecePath(pieceIndex)))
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

func (me *fileTorrentImpl) writeReleasedBoundaryPieces(fileIndex int, f file) error {
	for pieceIndex := f.beginPieceIndex(); pieceIndex < f.endPieceIndex(); pieceIndex++ {
		fileExtent, ok := me.fileExtentInBoundaryPiece(fileIndex, pieceIndex)
		if !ok {
			continue
		}
		if err := me.writeReleasedBoundaryPiece(f, pieceIndex, fileExtent); err != nil {
			return err
		}
	}
	return nil
}

func (me *fileTorrentImpl) validateReleasedBoundaryPieces(fileIndex int, f file) error {
	for pieceIndex := f.beginPieceIndex(); pieceIndex < f.endPieceIndex(); pieceIndex++ {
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

func (me *fileTorrentImpl) writeReleasedBoundaryPiece(f file, pieceIndex int, extent segments.Extent) error {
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
			return fmt.Errorf("released file boundary source %q is missing: %w", sourcePath, err)
		}
		return fmt.Errorf("opening released file boundary source %q: %w", sourcePath, err)
	}
	defer in.Close()
	if _, err := in.Seek(extent.Start, io.SeekStart); err != nil {
		return fmt.Errorf("seeking released file boundary %q: %w", sourcePath, err)
	}
	outPath := f.releasedPiecePath(pieceIndex)
	if err := os.MkdirAll(filepath.Dir(outPath), modes.dir); err != nil {
		return err
	}
	out, err := os.OpenFile(outPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, modes.file)
	if err != nil {
		return fmt.Errorf("creating released file boundary %q: %w", outPath, err)
	}
	written, copyErr := io.CopyN(out, in, extent.Length)
	closeErr := out.Close()
	if copyErr != nil {
		return fmt.Errorf("copying released file boundary %q: wrote %d/%d: %w", sourcePath, written, extent.Length, copyErr)
	}
	if closeErr != nil {
		return closeErr
	}
	return nil
}

func (me *fileTorrentImpl) loadReleasedFileMarkers() {
	for i := range me.files {
		if me.isPadding(i) {
			continue
		}
		f := me.file(i)
		if _, err := os.Stat(f.releasedFilePath()); err == nil {
			if err := me.validateReleasedBoundaryPieces(i, f); err != nil {
				me.logger().Warn("ignoring invalid released file marker", "file", f.safeOsPath, "err", err)
				if err := me.removeReleasedFileStorage(f); err != nil {
					me.logger().Warn("error removing invalid released file marker", "file", f.safeOsPath, "err", err)
				}
				continue
			}
			f.mu.Lock()
			f.released = true
			f.mu.Unlock()
		}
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
	// It might be possible to have a writable handle shared files cache if we need it.
	me.logger().Debug("openForWrite", "file.safeOsPath", file.safeOsPath)
	file.mu.RLock()
	if file.released {
		file.mu.RUnlock()
		return nil, ErrFileReleased
	}
	path := me.pathForWrite(&file)
	file.mu.RUnlock()
	return me.io.openForWrite(path, file.FileInfo.Length)
}
