package pitr

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/internal/bytemap"
)

const (
	fileStoreTempPrefix = ".pitr-tmp-"

	// DefaultFileMaxGetBytes caps FileStore.Get reads to match S3Store's
	// DefaultS3MaxGetBytes safety margin (DefaultMaxDecompressedSize + 1 MiB).
	DefaultFileMaxGetBytes int64 = DefaultS3MaxGetBytes

	// DefaultFileOrphanTempMaxAge is the minimum age an orphaned .pitr-tmp-*
	// file must reach before automatic cleanup removes it, preventing races
	// with concurrent writers in other processes.
	DefaultFileOrphanTempMaxAge = 1 * time.Hour
)

// FileStore is a crash-safe local filesystem ObjectStore using atomic
// temp-file write + fsync + rename + parent directory fsync.
type FileStore struct {
	root string
	// MaxGetBytes caps the maximum object size FileStore.Get will read into
	// memory. Zero defaults to DefaultFileMaxGetBytes.
	MaxGetBytes int64

	activeMu    sync.Mutex
	activeTemps bytemap.Set
}

// NewFileStore creates a FileStore rooted at rootDir, creating the directory if needed.
func NewFileStore(rootDir string) (*FileStore, error) {
	if rootDir == "" {
		return nil, fmt.Errorf("%w: empty root directory", ErrInvalidKey)
	}
	absRoot, err := filepath.Abs(rootDir)
	if err != nil {
		return nil, fmt.Errorf("pitr: resolve file store root: %w", err)
	}
	if err := os.MkdirAll(absRoot, 0o750); err != nil {
		return nil, fmt.Errorf("pitr: create file store root: %w", err)
	}
	return &FileStore{
		root:        absRoot,
		MaxGetBytes: DefaultFileMaxGetBytes,
	}, nil
}

func (f *FileStore) maxGetBytes() int64 {
	if f.MaxGetBytes > 0 {
		return f.MaxGetBytes
	}
	return DefaultFileMaxGetBytes
}

func (f *FileStore) createActiveTemp(parent string) (*os.File, string, error) {
	f.activeMu.Lock()
	defer f.activeMu.Unlock()
	tmp, err := os.CreateTemp(parent, fileStoreTempPrefix)
	if err != nil {
		return nil, "", err
	}
	tmpPath := tmp.Name()
	f.activeTemps.AddString(tmpPath)
	return tmp, tmpPath, nil
}

func (f *FileStore) unregisterActiveTemp(path string) {
	f.activeMu.Lock()
	f.activeTemps.DeleteString(path)
	f.activeMu.Unlock()
}

func (f *FileStore) isActiveTemp(path string) bool {
	f.activeMu.Lock()
	ok := f.activeTemps.HasString(path)
	f.activeMu.Unlock()
	return ok
}

func (f *FileStore) removeIfNotActive(path string) (bool, error) {
	f.activeMu.Lock()
	defer f.activeMu.Unlock()
	if f.activeTemps.HasString(path) {
		return false, nil
	}
	err := os.Remove(path)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return false, err
	}
	return err == nil, nil
}

func safeJoinUnder(root, relSlash string) (string, error) {
	target := filepath.Join(root, filepath.FromSlash(relSlash))
	rel, err := filepath.Rel(root, target)
	if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", ErrInvalidKey
	}
	return target, nil
}

func renameAndSyncDir(src, target string, strictSync bool) error {
	if err := os.Rename(src, target); err != nil {
		return fmt.Errorf("pitr: rename %q -> %q: %w", src, target, err)
	}
	if err := syncDir(filepath.Dir(target)); err != nil && strictSync {
		return fmt.Errorf("pitr: fsync parent directory: %w", err)
	}
	return nil
}

func writeTempAndRename(tmp *os.File, tmpPath, target string, data []byte, strictSync bool) error {
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if len(data) > 0 {
		n, err := tmp.Write(data)
		if err != nil {
			_ = tmp.Close()
			return fmt.Errorf("pitr: write temp file %q: %w", tmpPath, err)
		}
		if n != len(data) {
			_ = tmp.Close()
			return fmt.Errorf("pitr: short write %q: %d != %d", tmpPath, n, len(data))
		}
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("pitr: fsync temp file %q: %w", tmpPath, err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("pitr: close temp file %q: %w", tmpPath, err)
	}
	if err := os.Rename(tmpPath, target); err != nil {
		return fmt.Errorf("pitr: rename %q -> %q: %w", tmpPath, target, err)
	}
	cleanup = false
	if err := syncDir(filepath.Dir(target)); err != nil && strictSync {
		return fmt.Errorf("pitr: fsync parent directory: %w", err)
	}
	return nil
}

func (f *FileStore) resolveKey(key string) (string, error) {
	if err := ValidateKey(key); err != nil {
		return "", err
	}
	return safeJoinUnder(f.root, key)
}

func (f *FileStore) Put(ctx context.Context, key string, data []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	target, err := f.resolveKey(key)
	if err != nil {
		return err
	}
	parent := filepath.Dir(target)
	if err := os.MkdirAll(parent, 0o750); err != nil {
		return fmt.Errorf("pitr: create parent directory: %w", err)
	}
	tmp, tmpPath, err := f.createActiveTemp(parent)
	if err != nil {
		return fmt.Errorf("pitr: create temp file: %w", err)
	}
	defer f.unregisterActiveTemp(tmpPath)
	return writeTempAndRename(tmp, tmpPath, target, data, true)
}

func (f *FileStore) openRegular(ctx context.Context, key string) (*os.File, os.FileInfo, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	target, err := f.resolveKey(key)
	if err != nil {
		return nil, nil, err
	}
	file, err := os.Open(target)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, nil, ErrNotFound
		}
		return nil, nil, fmt.Errorf("pitr: open object %q: %w", key, err)
	}
	info, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, nil, fmt.Errorf("pitr: stat object %q: %w", key, err)
	}
	if info.IsDir() {
		_ = file.Close()
		return nil, nil, ErrNotFound
	}
	return file, info, nil
}

func (f *FileStore) Get(ctx context.Context, key string) ([]byte, error) {
	file, info, err := f.openRegular(ctx, key)
	if err != nil {
		return nil, err
	}
	defer func() { _ = file.Close() }()
	limit := f.maxGetBytes()
	if info.Size() > limit {
		return nil, fmt.Errorf("%w: file object %q size %d exceeds limit %d bytes", ErrCorrupted, key, info.Size(), limit)
	}
	data, err := readBoundedBody(file, info.Size(), limit)
	if err != nil {
		return nil, fmt.Errorf("pitr: read object %q: %w", key, err)
	}
	return data, nil
}

// Open implements StreamingObjectStore by returning an open read-only file
// descriptor without buffering the object in memory.
func (f *FileStore) Open(ctx context.Context, key string) (io.ReadCloser, ObjectInfo, error) {
	file, info, err := f.openRegular(ctx, key)
	if err != nil {
		return nil, ObjectInfo{}, err
	}
	return file, ObjectInfo{Key: key, Size: info.Size(), ModTime: info.ModTime().UTC()}, nil
}

func (f *FileStore) walkFiles(ctx context.Context, fn func(path string, d fs.DirEntry) error) error {
	return filepath.WalkDir(f.root, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			if errors.Is(walkErr, fs.ErrNotExist) {
				return nil
			}
			return walkErr
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		return fn(path, d)
	})
}

// ListTempFiles returns any orphaned partial upload temporary files (.pitr-tmp-*)
// under the FileStore root.
func (f *FileStore) ListTempFiles(ctx context.Context) ([]ObjectInfo, error) {
	return f.listFiles(ctx, "", true)
}

// SweepTempFiles removes orphaned partial upload temporary files (.pitr-tmp-*)
// under the FileStore root and returns the deleted count and reclaimed bytes.
func (f *FileStore) SweepTempFiles(ctx context.Context) (int, int64, error) {
	return f.cleanTempFiles(ctx, 0, true)
}

func (f *FileStore) statTarget(ctx context.Context, key string) (string, os.FileInfo, error) {
	if err := ctx.Err(); err != nil {
		return "", nil, err
	}
	target, err := f.resolveKey(key)
	if err != nil {
		return "", nil, err
	}
	info, err := os.Stat(target)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return target, nil, ErrNotFound
		}
		return target, nil, fmt.Errorf("pitr: stat object %q: %w", key, err)
	}
	if info.IsDir() {
		return target, nil, ErrNotFound
	}
	return target, info, nil
}

func (f *FileStore) Head(ctx context.Context, key string) (ObjectInfo, error) {
	_, info, err := f.statTarget(ctx, key)
	if err != nil {
		return ObjectInfo{}, err
	}
	return ObjectInfo{Key: key, Size: info.Size(), ModTime: info.ModTime().UTC()}, nil
}

func (f *FileStore) Delete(ctx context.Context, key string) error {
	target, _, err := f.statTarget(ctx, key)
	if errors.Is(err, ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if err := os.Remove(target); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("pitr: delete object %q: %w", key, err)
	}
	if err := syncDir(filepath.Dir(target)); err != nil {
		return fmt.Errorf("pitr: fsync parent directory after delete: %w", err)
	}
	return nil
}

func (f *FileStore) List(ctx context.Context, prefix string) ([]ObjectInfo, error) {
	return f.listFiles(ctx, prefix, false)
}

func (f *FileStore) listFiles(ctx context.Context, prefix string, temporary bool) ([]ObjectInfo, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := ValidatePrefix(prefix); err != nil {
		return nil, err
	}

	var results []ObjectInfo
	err := f.walkFiles(ctx, func(path string, d fs.DirEntry) error {
		if strings.HasPrefix(d.Name(), fileStoreTempPrefix) != temporary {
			return nil
		}
		rel, err := filepath.Rel(f.root, path)
		if err != nil {
			return err
		}
		key := filepath.ToSlash(rel)
		if !strings.HasPrefix(key, prefix) {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return err
		}
		results = append(results, ObjectInfo{
			Key:     key,
			Size:    info.Size(),
			ModTime: info.ModTime().UTC(),
		})
		return nil
	})
	if err != nil {
		if temporary {
			return nil, fmt.Errorf("pitr: list temp files: %w", err)
		}
		return nil, fmt.Errorf("pitr: list objects: %w", err)
	}

	slices.SortFunc(results, compareObjectKeys)
	return results, nil
}

// CleanOrphanTempFiles removes stale .pitr-tmp-* files left behind by crashed
// writers under the store root. Files actively written by this FileStore are
// always skipped; when minAge > 0, only temp files whose modification time is
// strictly older than time.Now().Add(-minAge) are removed so concurrent writers
// in other processes are never raced. A negative minAge defaults to
// DefaultFileOrphanTempMaxAge.
func (f *FileStore) CleanOrphanTempFiles(ctx context.Context, minAge time.Duration) (int, error) {
	if minAge < 0 {
		minAge = DefaultFileOrphanTempMaxAge
	}
	removed, _, err := f.cleanTempFiles(ctx, minAge, false)
	return removed, err
}

func (f *FileStore) cleanTempFiles(ctx context.Context, minAge time.Duration, strictSync bool) (int, int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, 0, err
	}
	var cutoff time.Time
	if minAge > 0 {
		cutoff = time.Now().Add(-minAge)
	}
	removed := 0
	var reclaimed int64
	var touchedDirs bytemap.Set
	var touchedDirList []string
	err := f.walkFiles(ctx, func(path string, d fs.DirEntry) error {
		if !strings.HasPrefix(d.Name(), fileStoreTempPrefix) || f.isActiveTemp(path) {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return err
		}
		if !info.Mode().IsRegular() || (minAge > 0 && !info.ModTime().Before(cutoff)) {
			return nil
		}
		// Atomically check activeTemps and unlink under activeMu so a concurrent
		// Put creating a new temp file can never be raced.
		deleted, err := f.removeIfNotActive(path)
		if err != nil {
			return fmt.Errorf("pitr: remove temp file %q: %w", path, err)
		}
		if deleted {
			removed++
			reclaimed += info.Size()
			dir := filepath.Dir(path)
			if touchedDirs.AddString(dir) {
				touchedDirList = append(touchedDirList, dir)
			}
		}
		return nil
	})
	if err != nil {
		return removed, reclaimed, fmt.Errorf("pitr: clean temp files: %w", err)
	}
	for _, dir := range touchedDirList {
		if err := syncDir(dir); err != nil && strictSync {
			return removed, reclaimed, fmt.Errorf("pitr: fsync dir after temp sweep: %w", err)
		}
	}
	return removed, reclaimed, nil
}

func syncDir(dirPath string) error {
	dir, err := os.Open(dirPath)
	if err != nil {
		return err
	}
	syncErr := dir.Sync()
	closeErr := dir.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}
