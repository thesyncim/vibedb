package pitr

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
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
	if err := os.Remove(path); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

func (f *FileStore) resolveKey(key string) (string, error) {
	if err := ValidateKey(key); err != nil {
		return "", err
	}
	target := filepath.Join(f.root, filepath.FromSlash(key))
	rel, err := filepath.Rel(f.root, target)
	if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", ErrInvalidKey
	}
	return target, nil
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
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
		f.unregisterActiveTemp(tmpPath)
	}()

	if len(data) > 0 {
		n, err := tmp.Write(data)
		if err != nil {
			_ = tmp.Close()
			return fmt.Errorf("pitr: write temp file: %w", err)
		}
		if n != len(data) {
			_ = tmp.Close()
			return fmt.Errorf("pitr: short write: %d != %d", n, len(data))
		}
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("pitr: fsync temp file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("pitr: close temp file: %w", err)
	}
	if err := os.Rename(tmpPath, target); err != nil {
		return fmt.Errorf("pitr: atomic rename: %w", err)
	}
	cleanup = false

	if err := syncDir(parent); err != nil {
		return fmt.Errorf("pitr: fsync parent directory: %w", err)
	}
	return nil
}

func (f *FileStore) Get(ctx context.Context, key string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	target, err := f.resolveKey(key)
	if err != nil {
		return nil, err
	}
	file, err := os.Open(target)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("pitr: open object %q: %w", key, err)
	}
	defer func() {
		_ = file.Close()
	}()
	info, err := file.Stat()
	if err != nil {
		return nil, fmt.Errorf("pitr: stat object %q: %w", key, err)
	}
	if info.IsDir() {
		return nil, ErrNotFound
	}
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
	if err := ctx.Err(); err != nil {
		return nil, ObjectInfo{}, err
	}
	target, err := f.resolveKey(key)
	if err != nil {
		return nil, ObjectInfo{}, err
	}
	file, err := os.Open(target)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, ObjectInfo{}, ErrNotFound
		}
		return nil, ObjectInfo{}, fmt.Errorf("pitr: open object %q: %w", key, err)
	}
	info, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, ObjectInfo{}, fmt.Errorf("pitr: stat object %q: %w", key, err)
	}
	if info.IsDir() {
		_ = file.Close()
		return nil, ObjectInfo{}, ErrNotFound
	}
	return file, ObjectInfo{
		Key:     key,
		Size:    info.Size(),
		ModTime: info.ModTime().UTC(),
	}, nil
}

// ListTempFiles returns any orphaned partial upload temporary files (.pitr-tmp-*)
// under the FileStore root.
func (f *FileStore) ListTempFiles(ctx context.Context) ([]ObjectInfo, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var results []ObjectInfo
	err := filepath.WalkDir(f.root, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			if errors.Is(walkErr, fs.ErrNotExist) {
				return nil
			}
			return walkErr
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if d.IsDir() || !strings.HasPrefix(d.Name(), fileStoreTempPrefix) {
			return nil
		}
		rel, err := filepath.Rel(f.root, path)
		if err != nil {
			return err
		}
		info, err := d.Info()
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return err
		}
		results = append(results, ObjectInfo{
			Key:     filepath.ToSlash(rel),
			Size:    info.Size(),
			ModTime: info.ModTime().UTC(),
		})
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("pitr: list temp files: %w", err)
	}
	sort.Slice(results, func(i, j int) bool { return results[i].Key < results[j].Key })
	return results, nil
}

// SweepTempFiles removes orphaned partial upload temporary files (.pitr-tmp-*)
// under the FileStore root and returns the deleted count and reclaimed bytes.
func (f *FileStore) SweepTempFiles(ctx context.Context) (int, int64, error) {
	temps, err := f.ListTempFiles(ctx)
	if err != nil {
		return 0, 0, err
	}
	deleted := 0
	var bytes int64
	var syncedDirs bytemap.Set
	var syncedDirList []string
	for _, tmp := range temps {
		if err := ctx.Err(); err != nil {
			return deleted, bytes, err
		}
		target := filepath.Join(f.root, filepath.FromSlash(tmp.Key))
		if err := os.Remove(target); err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				continue
			}
			return deleted, bytes, fmt.Errorf("pitr: remove temp file %q: %w", tmp.Key, err)
		}
		deleted++
		bytes += tmp.Size
		dir := filepath.Dir(target)
		if syncedDirs.AddString(dir) {
			syncedDirList = append(syncedDirList, dir)
		}
	}
	for _, dir := range syncedDirList {
		_ = syncDir(dir)
	}
	return deleted, bytes, nil
}

func (f *FileStore) Head(ctx context.Context, key string) (ObjectInfo, error) {
	if err := ctx.Err(); err != nil {
		return ObjectInfo{}, err
	}
	target, err := f.resolveKey(key)
	if err != nil {
		return ObjectInfo{}, err
	}
	info, err := os.Stat(target)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return ObjectInfo{}, ErrNotFound
		}
		return ObjectInfo{}, fmt.Errorf("pitr: stat object %q: %w", key, err)
	}
	if info.IsDir() {
		return ObjectInfo{}, ErrNotFound
	}
	return ObjectInfo{
		Key:     key,
		Size:    info.Size(),
		ModTime: info.ModTime().UTC(),
	}, nil
}

func (f *FileStore) Delete(ctx context.Context, key string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	target, err := f.resolveKey(key)
	if err != nil {
		return err
	}
	info, err := os.Stat(target)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("pitr: stat object %q for delete: %w", key, err)
	}
	if info.IsDir() {
		return nil
	}
	if err := os.Remove(target); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("pitr: delete object %q: %w", key, err)
	}
	if err := syncDir(filepath.Dir(target)); err != nil {
		return fmt.Errorf("pitr: fsync parent directory after delete: %w", err)
	}
	return nil
}

func (f *FileStore) List(ctx context.Context, prefix string) ([]ObjectInfo, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := ValidatePrefix(prefix); err != nil {
		return nil, err
	}

	var results []ObjectInfo
	err := filepath.WalkDir(f.root, func(path string, d fs.DirEntry, walkErr error) error {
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
		if strings.HasPrefix(d.Name(), fileStoreTempPrefix) {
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
		return nil, fmt.Errorf("pitr: list objects: %w", err)
	}

	sort.Slice(results, func(i, j int) bool {
		return results[i].Key < results[j].Key
	})
	return results, nil
}

// CleanOrphanTempFiles removes stale .pitr-tmp-* files left behind by crashed
// writers under the store root. Files actively written by this FileStore are
// always skipped; when minAge > 0, only temp files whose modification time is
// strictly older than time.Now().Add(-minAge) are removed so concurrent writers
// in other processes are never raced. A negative minAge defaults to
// DefaultFileOrphanTempMaxAge.
func (f *FileStore) CleanOrphanTempFiles(ctx context.Context, minAge time.Duration) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if minAge < 0 {
		minAge = DefaultFileOrphanTempMaxAge
	}
	var cutoff time.Time
	if minAge > 0 {
		cutoff = time.Now().Add(-minAge)
	}

	removed := 0
	var touchedDirs bytemap.Set
	var touchedDirList []string
	err := filepath.WalkDir(f.root, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			if errors.Is(walkErr, fs.ErrNotExist) {
				return nil
			}
			return walkErr
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if d.IsDir() || !strings.HasPrefix(d.Name(), fileStoreTempPrefix) {
			return nil
		}
		if f.isActiveTemp(path) {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return err
		}
		if !info.Mode().IsRegular() {
			return nil
		}
		if minAge > 0 && !info.ModTime().Before(cutoff) {
			return nil
		}
		// Atomically check activeTemps and unlink under activeMu so a concurrent
		// Put creating a new temp file can never be raced.
		deleted, err := f.removeIfNotActive(path)
		if err != nil {
			return fmt.Errorf("pitr: remove orphan temp file %q: %w", path, err)
		}
		if deleted {
			removed++
			dir := filepath.Dir(path)
			if touchedDirs.AddString(dir) {
				touchedDirList = append(touchedDirList, dir)
			}
		}
		return nil
	})
	if err != nil {
		return removed, fmt.Errorf("pitr: clean orphan temp files: %w", err)
	}
	for _, dir := range touchedDirList {
		_ = syncDir(dir)
	}
	return removed, nil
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
