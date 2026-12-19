package storage

import (
	"os"
)

// Renames from to to, failing with an error matching fs.ErrExist if to already exists. Platform
// implementations use an atomic rename where the OS and filesystem support it, and otherwise fall
// back to renameNoReplaceFallback.
func renameNoReplace(from, to string) error {
	return renameNoReplaceSys(from, to)
}

// Portable no-replace rename. A hard link fails atomically with fs.ErrExist if the target exists.
// Never falls back to a racy Lstat+os.Rename, which could overwrite an unrelated file created
// concurrently. Once os.Link commits the target, temp-file cleanup is best-effort so callers track
// the committed destination accurately.
func renameNoReplaceFallback(from, to string) error {
	if err := os.Link(from, to); err != nil {
		return err
	}
	_ = os.Remove(from)
	return nil
}
