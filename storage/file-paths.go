package storage

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/anacrolix/torrent/metainfo"
)

// Determines the filepath to be used for each file in a torrent.
type FilePathMaker func(opts FilePathMakerOpts) string

// FilePathMakerErr determines the filepath to be used for each file in a torrent and can return an
// error. When set on NewFileClientOpts, it takes precedence over FilePathMaker.
type FilePathMakerErr func(opts FilePathMakerOpts) (string, error)

// Determines the directory for a given torrent within a storage client.
type TorrentDirFilePathMaker func(baseDir string, info *metainfo.Info, infoHash metainfo.Hash) string

// Info passed to a FilePathMaker.
type FilePathMakerOpts struct {
	Info        *metainfo.Info
	InfoHash    metainfo.Hash
	File        *metainfo.FileInfo
	FileIndex   int
	DefaultPath string
}

// FilePlan is the storage-backed file layout for one torrent file.
type FilePlan struct {
	Index               int
	Path                string
	DisplayPath         string
	Length              int64
	TorrentOffset       int64
	BeginPieceIndex     int
	EndPieceIndex       int
	FileInfo            metainfo.FileInfo
	DefaultPath         string
	StorageRelativePath string
	StoragePath         string
}

// FileLayoutPlan is the storage-backed file layout for a torrent.
type FileLayoutPlan struct {
	TorrentDir string
	Files      []FilePlan
}

// defaultPathMaker just returns the storage client's base directory.
func defaultPathMaker(baseDir string, info *metainfo.Info, infoHash metainfo.Hash) string {
	return baseDir
}

func defaultFilePath(info *metainfo.Info, file *metainfo.FileInfo) string {
	var parts []string
	if info.BestName() != metainfo.NoName {
		parts = append(parts, info.BestName())
	}
	return filepath.Join(append(parts, file.BestPath()...)...)
}

func withFilePathDefaults(opts NewFileClientOpts) NewFileClientOpts {
	if opts.TorrentDirMaker == nil {
		opts.TorrentDirMaker = defaultPathMaker
	}
	if opts.FilePathMaker == nil {
		opts.FilePathMaker = func(opts FilePathMakerOpts) string {
			if opts.DefaultPath != "" {
				return opts.DefaultPath
			}
			return defaultFilePath(opts.Info, opts.File)
		}
	}
	return opts
}

func infoHashPathMaker(baseDir string, info *metainfo.Info, infoHash metainfo.Hash) string {
	return filepath.Join(baseDir, infoHash.HexString())
}

// InfoHashPathMaker stores each torrent under a directory named by infohash.
func InfoHashPathMaker(baseDir string, info *metainfo.Info, infoHash metainfo.Hash) string {
	return infoHashPathMaker(baseDir, info, infoHash)
}

// PlanFiles applies file storage path configuration and safety checks to torrent file metadata
// without opening or creating any storage files.
func PlanFiles(opts NewFileClientOpts, info *metainfo.Info, infoHash metainfo.Hash) (FileLayoutPlan, error) {
	if info == nil {
		return FileLayoutPlan{}, errors.New("nil info")
	}
	opts = withFilePathDefaults(opts)
	dir := opts.TorrentDirMaker(opts.ClientBaseDir, info, infoHash)
	metainfoFileInfos := info.UpvertedFiles()
	files := make([]FilePlan, 0, len(metainfoFileInfos))
	filePaths := make([]string, len(metainfoFileInfos))
	for i, fileInfo := range metainfoFileInfos {
		defaultPath := defaultFilePath(info, &fileInfo)
		makerOpts := FilePathMakerOpts{
			Info:        info,
			InfoHash:    infoHash,
			File:        &fileInfo,
			FileIndex:   i,
			DefaultPath: defaultPath,
		}
		var madePath string
		if opts.FilePathMakerErr != nil {
			var err error
			madePath, err = opts.FilePathMakerErr(makerOpts)
			if err != nil {
				return FileLayoutPlan{}, fmt.Errorf("file %v: making path: %w", i, err)
			}
		} else {
			madePath = opts.FilePathMaker(makerOpts)
		}
		filePath := filepath.Join(dir, madePath)
		if filepath.Clean(filePath) == filepath.Clean(dir) && !info.IsDir() {
			// A single-file torrent with no usable name, such as "" or ".", would be stored at the
			// torrent directory itself. Name the file after the infohash instead.
			filePath = filepath.Join(dir, infoHash.HexString())
			madePath = infoHash.HexString()
		}
		if !isSubFilepath(dir, filePath) {
			return FileLayoutPlan{}, fmt.Errorf("file %v: path %q is not sub path of %q", i, filePath, dir)
		}
		if isPieceCompletionFilePath(opts.ClientBaseDir, filePath) {
			return FileLayoutPlan{}, fmt.Errorf("file %v: path %q is reserved for piece completion", i, filePath)
		}
		filePaths[i] = filePath
		fi := fileInfo
		fi.Path = append([]string(nil), fi.Path...)
		fi.PathUtf8 = append([]string(nil), fi.PathUtf8...)
		fi.SymlinkPath = append([]string(nil), fi.SymlinkPath...)
		files = append(files, FilePlan{
			Index:               i,
			Path:                strings.Join(append([]string{info.BestName()}, fileInfo.BestPath()...), "/"),
			DisplayPath:         fileInfo.DisplayPath(info),
			Length:              fileInfo.Length,
			TorrentOffset:       fileInfo.TorrentOffset,
			BeginPieceIndex:     fileInfo.BeginPieceIndex(info.PieceLength),
			EndPieceIndex:       fileInfo.EndPieceIndex(info.PieceLength),
			FileInfo:            fi,
			DefaultPath:         defaultPath,
			StorageRelativePath: madePath,
			StoragePath:         filePath,
		})
	}
	if err := checkTorrentFilePaths(dir, filePaths, metainfoFileInfos, opts.partFiles()); err != nil {
		return FileLayoutPlan{}, err
	}
	return FileLayoutPlan{
		TorrentDir: dir,
		Files:      files,
	}, nil
}

// Whether sub is base or a path under it, as spelled.
func isSubFilepath(base, sub string) bool {
	rel, err := filepath.Rel(base, sub)
	if err != nil {
		return false
	}
	if rel == ".." || strings.HasPrefix(rel, ".."+string(os.PathSeparator)) {
		return false
	}
	// Rel doesn't compare names the way the filesystem does. On Windows it uses
	// strings.EqualFold, which takes "Kodi" (Kelvin sign) for "Kodi", and "kodi" too, which a
	// case-sensitive directory keeps apart. So sub can leave base through ".." and come back down
	// a different directory that Rel mistakes for base. Only accept rel if it leads from base to
	// sub as spelled.
	return filepath.Join(base, rel) == filepath.Clean(sub)
}

// Checks that the OS paths for a torrent's files are distinct files under dir. Files can't share a
// path, be at the torrent directory itself, be at another file's part file path (when part files
// are used), or be at a path another file needs as a directory. Any of those would have files
// truncate or overwrite each other's data. Padding files (BEP 47) of the same length may share a
// path, since they all hold the same zeroes: some torrent creators name them by their length.
func checkTorrentFilePaths(dir string, filePaths []string, fileInfos []metainfo.FileInfo, partFiles bool) error {
	type claim struct {
		fileIndex int
		isDir     bool
	}
	claims := make(map[string]claim)
	add := func(rel string, fileIndex int, isDir bool) error {
		prev, ok := claims[rel]
		if !ok {
			claims[rel] = claim{fileIndex, isDir}
			return nil
		}
		if isDir && prev.isDir {
			return nil
		}
		if !isDir && !prev.isDir && samePaddingFile(&fileInfos[fileIndex], &fileInfos[prev.fileIndex]) {
			return nil
		}
		return fmt.Errorf("file %v: path %q conflicts with file %v", fileIndex, rel, prev.fileIndex)
	}
	for i, filePath := range filePaths {
		rel, err := filepath.Rel(dir, filePath)
		if err != nil {
			return fmt.Errorf("file %v: %w", i, err)
		}
		if rel == "." {
			return fmt.Errorf("file %v: path %q is the torrent directory", i, filePath)
		}
		if err := add(rel, i, false); err != nil {
			return err
		}
		if partFiles {
			if err := add(rel+partFileSuffix, i, false); err != nil {
				return err
			}
		}
		for d := filepath.Dir(rel); d != "."; d = filepath.Dir(d) {
			if err := add(d, i, true); err != nil {
				return err
			}
		}
	}
	return nil
}

// Checks that no two of a torrent's files that are already on disk are the same file.
// checkTorrentFilePaths compares paths as strings, but distinct paths can name one file: on a
// case-insensitive or normalizing file system ("a" and "A"), or through hard links or symlinks. A
// torrent could then list a file that's already there under many names, and the initial hash check
// would test the file's bytes against a guess for each of them. Padding files aren't stored, so they
// don't count.
func checkTorrentFilesDistinct(filePaths []string, fileInfos []metainfo.FileInfo, partFiles bool) error {
	type key struct {
		size    int64
		modTime time.Time
	}
	type existing struct {
		fileIndex int
		fi        os.FileInfo
	}
	// Only files that agree on these can be the same file, which keeps the comparisons down.
	byKey := make(map[key][]existing)
	for i, filePath := range filePaths {
		if isPaddingFile(&fileInfos[i]) {
			continue
		}
		names := []string{filePath}
		if partFiles {
			names = append(names, filePath+partFileSuffix)
		}
		for _, name := range names {
			fi, err := os.Stat(name)
			if err != nil || !fi.Mode().IsRegular() {
				// Nothing that can be read as the file's data.
				continue
			}
			k := key{fi.Size(), fi.ModTime()}
			for _, prev := range byKey[k] {
				if prev.fileIndex != i && os.SameFile(prev.fi, fi) {
					return fmt.Errorf("file %v: %q is the same file as file %v", i, name, prev.fileIndex)
				}
			}
			byKey[k] = append(byKey[k], existing{i, fi})
		}
	}
	return nil
}

// Whether the file is a padding file (BEP 47).
func isPaddingFile(fi *metainfo.FileInfo) bool {
	return strings.ContainsRune(fi.Attr, 'p')
}

// Whether two files are padding files with the same contents, so they can share a path.
func samePaddingFile(a, b *metainfo.FileInfo) bool {
	return isPaddingFile(a) && isPaddingFile(b) && a.Length == b.Length
}
