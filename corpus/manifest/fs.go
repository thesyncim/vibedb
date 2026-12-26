package manifest

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"strconv"
	"strings"
	"sync"
)

var copyBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 32*1024)
		return &b
	},
}

func splitSafeSegments(relPath string) ([]string, error) {
	if relPath == "" || strings.HasPrefix(relPath, "/") || strings.HasSuffix(relPath, "/") || strings.ContainsRune(relPath, '\\') {
		return nil, fmt.Errorf("%w: %q", ErrUnsafePath, relPath)
	}
	parts := strings.Split(relPath, "/")
	for _, seg := range parts {
		if seg == "" || seg == "." || seg == ".." {
			return nil, fmt.Errorf("%w: %q", ErrUnsafePath, relPath)
		}
	}
	return parts, nil
}

func matchesAnySameFile(cand os.FileInfo, liveInfos []os.FileInfo) bool {
	for _, live := range liveInfos {
		if live != nil && os.SameFile(cand, live) {
			return true
		}
	}
	return false
}

func hashRegularInRoot(root *os.Root, dirFile *os.File, relPath string) (string, int64, error) {
	f, info, err := openRegularReadOnly(root, dirFile, relPath)
	if err != nil {
		return "", 0, err
	}
	defer func() { _ = f.Close() }()

	h := sha256.New()
	bufp := copyBufPool.Get().(*[]byte)
	n, err := io.CopyBuffer(h, f, *bufp)
	copyBufPool.Put(bufp)
	if err != nil {
		return "", 0, fmt.Errorf("manifest: read %q: %w", relPath, err)
	}
	if n != info.Size() {
		return "", 0, fmt.Errorf("%w: %q changed size during hash (read %d, stat %d)",
			ErrSizeMismatch, relPath, n, info.Size())
	}
	var sum [sha256.Size]byte
	h.Sum(sum[:0])
	return hex.EncodeToString(sum[:]), n, nil
}

// verifyFileRefInRoot opens ref.path without following symlinks, verifies its
// exact SizeBytes and SHA-256 digest, optionally fsyncs the artifact when
// syncFile is true, and returns the opened file's os.FileInfo.
func verifyFileRefInRoot(root *os.Root, dirFile *os.File, ref fileRef, syncFile bool) (os.FileInfo, error) {
	if err := ValidateRelativePath(ref.path); err != nil {
		return nil, fmt.Errorf("%s: %w", ref.role, err)
	}
	f, info, err := openRegularReadOnly(root, dirFile, ref.path)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", ref.role, err)
	}
	defer func() { _ = f.Close() }()

	if info.Size() != ref.sizeBytes {
		return nil, fmt.Errorf("%s (%q): %w: got %d, want %d",
			ref.role, ref.path, ErrSizeMismatch, info.Size(), ref.sizeBytes)
	}

	h := sha256.New()
	bufp := copyBufPool.Get().(*[]byte)
	n, err := io.CopyBuffer(h, f, *bufp)
	copyBufPool.Put(bufp)
	if err != nil {
		return nil, fmt.Errorf("%s (%q): read: %w", ref.role, ref.path, err)
	}
	if n != ref.sizeBytes {
		return nil, fmt.Errorf("%s (%q): %w: read %d bytes, want %d",
			ref.role, ref.path, ErrSizeMismatch, n, ref.sizeBytes)
	}
	var sum [sha256.Size]byte
	var hexBuf [sha256.Size * 2]byte
	h.Sum(sum[:0])
	hex.Encode(hexBuf[:], sum[:])
	if subtle.ConstantTimeCompare(hexBuf[:], []byte(ref.sha256)) != 1 {
		return nil, fmt.Errorf("%s (%q): %w: got %s, want %s",
			ref.role, ref.path, ErrChecksumMismatch, string(hexBuf[:]), ref.sha256)
	}
	if syncFile {
		if err := syncRegularArtifact(root, dirFile, f, ref.path, info); err != nil {
			return nil, fmt.Errorf("%s (%q): %w", ref.role, ref.path, err)
		}
	}
	return info, nil
}

func readBoundedRegularFile(root *os.Root, dirFile *os.File, name string, maxBytes int64) ([]byte, error) {
	f, info, err := openRegularReadOnly(root, dirFile, name)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()

	if info.Size() > maxBytes {
		return nil, fmt.Errorf("%w: %q size %d exceeds limit %d",
			ErrCorruptManifest, name, info.Size(), maxBytes)
	}
	readLimit := maxBytes
	if readLimit < math.MaxInt64 {
		readLimit++
	}
	data, err := io.ReadAll(io.LimitReader(f, readLimit))
	if err != nil {
		return nil, fmt.Errorf("manifest: read %q: %w", name, err)
	}
	if int64(len(data)) > maxBytes {
		return nil, fmt.Errorf("%w: %q exceeds limit %d", ErrCorruptManifest, name, maxBytes)
	}
	return data, nil
}

func writeFileAtomic(
	root *os.Root,
	dirFile *os.File,
	target string,
	data []byte,
	beforeRename func(tmpName string) error,
	syncHook func(label string) error,
) (renamed bool, err error) {
	tmpName, tmp, err := createExclusiveTemp(root, target)
	if err != nil {
		return false, err
	}
	keepTmp := false
	tmpClosed := false
	defer func() {
		if !tmpClosed {
			_ = tmp.Close()
		}
		if !keepTmp {
			_ = root.Remove(tmpName)
		}
	}()

	if err := writeAll(tmp, data); err != nil {
		return false, fmt.Errorf("manifest: write temp %q: %w", tmpName, err)
	}
	if err := fullSyncFile(tmp); err != nil {
		return false, fmt.Errorf("manifest: fsync temp %q: %w", tmpName, err)
	}
	tmpClosed = true
	if err := tmp.Close(); err != nil {
		return false, fmt.Errorf("manifest: close temp %q: %w", tmpName, err)
	}
	if beforeRename != nil {
		if err := beforeRename(tmpName); err != nil {
			if errors.Is(err, errSimulatedCrash) {
				keepTmp = true
			}
			return false, err
		}
	}
	if err := root.Rename(tmpName, target); err != nil {
		return false, fmt.Errorf("manifest: atomic rename %q -> %q: %w", tmpName, target, err)
	}
	keepTmp = true
	renamed = true

	if err := syncDirFile(dirFile, "rename:"+target, syncHook); err != nil {
		return true, fmt.Errorf("manifest: fsync directory after rename %q: %w", target, err)
	}
	return true, nil
}

func createExclusiveTemp(root *os.Root, label string) (string, *os.File, error) {
	const maxAttempts = 16
	for range maxAttempts {
		var rnd [8]byte
		if _, err := rand.Read(rnd[:]); err != nil {
			return "", nil, fmt.Errorf("manifest: generate temp suffix: %w", err)
		}
		tmpName := TempPrefix + label + "-" + hex.EncodeToString(rnd[:])
		f, err := root.OpenFile(tmpName, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
		if err == nil {
			return tmpName, f, nil
		}
		if errors.Is(err, os.ErrExist) {
			continue
		}
		return "", nil, fmt.Errorf("manifest: create temp %q: %w", tmpName, err)
	}
	return "", nil, fmt.Errorf("manifest: create temp file for %q: exhausted unique names", label)
}

func writeAll(w io.Writer, data []byte) error {
	for len(data) > 0 {
		n, err := w.Write(data)
		if n > 0 {
			data = data[n:]
		}
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
	}
	return nil
}

func formatCurrentPointer(gen uint64) []byte {
	return []byte(strconv.FormatUint(gen, 10) + "\n")
}

// parseCurrentPointer strictly accepts only the canonical format written by
// formatCurrentPointer: a base-10 positive uint64 followed by a single '\n'.
func parseCurrentPointer(data []byte) (uint64, error) {
	if len(data) < 2 || data[len(data)-1] != '\n' {
		return 0, fmt.Errorf("%w: invalid CURRENT pointer %q", ErrCorruptManifest, string(data))
	}
	s := string(data[:len(data)-1])
	if s == "" || s[0] == '0' {
		return 0, fmt.Errorf("%w: invalid CURRENT pointer %q", ErrCorruptManifest, string(data))
	}
	gen, err := strconv.ParseUint(s, 10, 64)
	if err != nil || gen == 0 || strconv.FormatUint(gen, 10) != s {
		return 0, fmt.Errorf("%w: invalid CURRENT pointer %q", ErrCorruptManifest, string(data))
	}
	return gen, nil
}

func isOwnedControlTempName(name string) bool {
	return strings.HasPrefix(name, TempPrefix+CurrentFilename+"-") ||
		strings.HasPrefix(name, TempPrefix+GenHWMFilename+"-") ||
		strings.HasPrefix(name, TempPrefix+ManifestPrefix)
}

func cleanOrphanTempFiles(root *os.Root, dirFile *os.File, syncHook func(label string) error) (int, error) {
	entries, err := fs.ReadDir(root.FS(), ".")
	if err != nil {
		return 0, fmt.Errorf("manifest: read directory for orphan cleanup: %w", err)
	}
	removed := 0
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasPrefix(name, TempPrefix) {
			continue
		}
		info, lerr := root.Lstat(name)
		if lerr != nil {
			if errors.Is(lerr, os.ErrNotExist) {
				continue
			}
			return removed, fmt.Errorf("manifest: lstat temp file %q: %w", name, lerr)
		}
		if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
			// Fail closed on symlinked or non-regular control temp files while
			// ignoring unrelated stray .tmp-* subdirectories.
			if isOwnedControlTempName(name) {
				return removed, fmt.Errorf("%w: orphaned control temp entry %q is not a regular file", ErrUnsafePath, name)
			}
			continue
		}
		if err := root.Remove(name); err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return removed, fmt.Errorf("manifest: remove orphaned temp %q: %w", name, err)
		}
		removed++
	}
	if removed > 0 {
		if err := syncDirFile(dirFile, "orphan-cleanup", syncHook); err != nil {
			return removed, fmt.Errorf("manifest: fsync directory after orphan cleanup: %w", err)
		}
	}
	return removed, nil
}

// errSimulatedCrash is used exclusively by white-box crash-recovery tests to
// halt publication mid-protocol without running defer cleanup of temp files.
var errSimulatedCrash = errors.New("manifest: simulated crash")
