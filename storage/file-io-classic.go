package storage

import (
	"errors"
	"io"
	"io/fs"
	"os"
	"sort"
	"sync"
)

type classicCachedWriter struct {
	f       *os.File
	refs    int
	retired bool
}

type classicFileIo struct {
	mu      sync.Mutex
	writers map[string]*classicCachedWriter
	closed  bool
	modes   fileModes
}

func newClassicFileIo() fileIo {
	return &classicFileIo{modes: defaultFileModes}
}

func (me *classicFileIo) setModes(modes fileModes) { me.modes = modes }

func (me *classicFileIo) Close() error {
	me.mu.Lock()
	defer me.mu.Unlock()
	_, _, err := me.closeWritersLocked()
	me.closed = true
	return err
}

func (me *classicFileIo) closeWriters() (closedPaths []string, remaining int, err error) {
	me.mu.Lock()
	defer me.mu.Unlock()
	if err := me.closedErr(); err != nil {
		return nil, 0, err
	}
	return me.closeWritersLocked()
}

func (me *classicFileIo) closeWriter(name string) error {
	me.mu.Lock()
	defer me.mu.Unlock()
	if err := me.closedErr(); err != nil {
		return err
	}
	return me.closeWriterLocked(name)
}

func (me *classicFileIo) rename(from, to string) error {
	me.mu.Lock()
	defer me.mu.Unlock()
	if err := me.closedErr(); err != nil {
		return err
	}
	err := me.closeWriterLocked(from)
	if renameErr := renameNoReplace(from, to); renameErr != nil {
		// Nothing was moved onto to, so its cached writer is still good, and pieces could be
		// writing through it right now.
		return errors.Join(err, renameErr)
	}
	return errors.Join(err, me.closeWriterLocked(to))
}

func (me *classicFileIo) remove(name string) error {
	me.mu.Lock()
	defer me.mu.Unlock()
	if err := me.closedErr(); err != nil {
		return err
	}
	closeErr := me.closeWriterLocked(name)
	rmErr := os.Remove(name)
	if errors.Is(rmErr, fs.ErrNotExist) && closeErr != nil {
		return closeErr
	}
	return errors.Join(closeErr, rmErr)
}

func (me *classicFileIo) flush(name string, offset, nbytes int64) error {
	me.mu.Lock()
	if err := me.closedErr(); err != nil {
		me.mu.Unlock()
		return err
	}
	if entry, ok := me.writers[name]; ok {
		entry.refs++
		me.mu.Unlock()
		syncErr := entry.f.Sync()
		closeErr := me.releaseWriterEntry(entry)
		return errors.Join(syncErr, closeErr)
	}
	me.mu.Unlock()
	return fsync(name)
}

func (me *classicFileIo) openForSharedRead(name string) (sharableReader, error) {
	me.mu.Lock()
	defer me.mu.Unlock()
	if err := me.closedErr(); err != nil {
		return nil, err
	}
	return os.Open(name)
}

func (me *classicFileIo) openForRead(name string) (fileReader, error) {
	me.mu.Lock()
	defer me.mu.Unlock()
	if err := me.closedErr(); err != nil {
		return nil, err
	}
	if entry, ok := me.writers[name]; ok {
		entry.refs++
		return &classicBorrowedFileReader{io: me, entry: entry}, nil
	}
	f, err := os.Open(name)
	return classicFileReader{f}, err
}

func (me *classicFileIo) openForWrite(p string, size int64) (f fileWriter, err error) {
	me.mu.Lock()
	defer me.mu.Unlock()
	if err := me.closedErr(); err != nil {
		return nil, err
	}
	if entry, ok := me.writers[p]; ok {
		entry.refs++
		return &classicFileWriter{io: me, entry: entry}, nil
	}
	cached, err := openFileExtra(p, os.O_RDWR, me.modes)
	if err != nil {
		return nil, err
	}
	err = truncateIfLarger(cached, size)
	if err != nil {
		cached.Close()
		return nil, err
	}
	if me.writers == nil {
		me.writers = make(map[string]*classicCachedWriter)
	}
	entry := &classicCachedWriter{f: cached, refs: 1}
	me.writers[p] = entry
	return &classicFileWriter{io: me, entry: entry}, nil
}

func (me *classicFileIo) releaseWriterEntry(entry *classicCachedWriter) error {
	me.mu.Lock()
	entry.refs--
	shouldClose := entry.refs == 0 && entry.retired
	me.mu.Unlock()
	if shouldClose {
		return entry.f.Close()
	}
	return nil
}

func (me *classicFileIo) closeWriterLocked(name string) error {
	if me.writers == nil {
		return nil
	}
	entry, ok := me.writers[name]
	if !ok {
		return nil
	}
	delete(me.writers, name)
	entry.retired = true
	if entry.refs == 0 {
		return entry.f.Close()
	}
	return nil
}

func (me *classicFileIo) closeWritersLocked() (closedPaths []string, remaining int, err error) {
	if me.writers == nil {
		return nil, 0, nil
	}
	closedPaths = make([]string, 0, len(me.writers))
	for name := range me.writers {
		closedPaths = append(closedPaths, name)
	}
	sort.Strings(closedPaths)
	for _, name := range closedPaths {
		entry := me.writers[name]
		delete(me.writers, name)
		entry.retired = true
		if entry.refs == 0 {
			err = errors.Join(err, entry.f.Close())
		}
	}
	return closedPaths, len(me.writers), err
}

func (me *classicFileIo) closedErr() error {
	if me.closed {
		return fs.ErrClosed
	}
	return nil
}

type classicFileWriter struct {
	io    *classicFileIo
	entry *classicCachedWriter
	once  sync.Once
	err   error
}

func (w *classicFileWriter) WriteAt(p []byte, off int64) (int, error) {
	return w.entry.f.WriteAt(p, off)
}

func (w *classicFileWriter) Close() error {
	w.once.Do(func() {
		w.err = w.io.releaseWriterEntry(w.entry)
	})
	return w.err
}

type classicFileReader struct {
	*os.File
}

func (c classicFileReader) writeToN(w io.Writer, n int64) (written int64, err error) {
	lw := limitWriter{
		rem: n,
		w:   w,
	}
	written, err = c.File.WriteTo(&lw)
	// The limit stops the copy at n bytes; that is not a failed write.
	if errors.Is(err, io.ErrShortWrite) && lw.rem == 0 {
		err = nil
	}
	return
}

func (c classicFileReader) seekDataOrEof(offset int64) (ret int64, err error) {
	ret, err = seekData(c.File, offset)
	if err == io.EOF {
		ret, err = c.File.Seek(0, io.SeekEnd)
	}
	return
}

// Reuses the open writer handle to avoid an extra open during piece hashing.
// Refcounted against classicFileIo so concurrent writer eviction waits until the
// borrowed reader finishes before closing the underlying *os.File.
type classicBorrowedFileReader struct {
	io    *classicFileIo
	entry *classicCachedWriter
	pos   int64
	once  sync.Once
	err   error
}

func (c *classicBorrowedFileReader) Close() error {
	c.once.Do(func() {
		c.err = c.io.releaseWriterEntry(c.entry)
	})
	return c.err
}

func (c *classicBorrowedFileReader) Read(p []byte) (n int, err error) {
	n, err = c.entry.f.ReadAt(p, c.pos)
	c.pos += int64(n)
	if err == io.EOF && n > 0 {
		err = nil
	}
	return
}

func (c *classicBorrowedFileReader) writeToN(w io.Writer, n int64) (written int64, err error) {
	written, err = io.Copy(w, io.NewSectionReader(c.entry.f, c.pos, n))
	c.pos += written
	return
}

func (c *classicBorrowedFileReader) seekDataOrEof(offset int64) (ret int64, err error) {
	ret, err = seekData(c.entry.f, offset)
	if err == io.EOF {
		var fi os.FileInfo
		fi, err = c.entry.f.Stat()
		if err != nil {
			return c.pos, err
		}
		ret = fi.Size()
		err = nil
	}
	if err != nil {
		return c.pos, err
	}
	c.pos = ret
	return
}

func truncateIfLarger(f *os.File, size int64) error {
	fi, err := f.Stat()
	if err != nil {
		return err
	}
	if fi.Size() <= size {
		return nil
	}
	return f.Truncate(size)
}
