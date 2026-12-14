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
	"os"
	"strconv"
	"strings"
)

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

func openRegularLockFile(root *os.Root, name string) (*os.File, error) {
	before, beforeErr := root.Lstat(name)
	if beforeErr != nil && !errors.Is(beforeErr, os.ErrNotExist) {
		return nil, fmt.Errorf("manifest: lstat lock file %q: %w", name, beforeErr)
	}
	if beforeErr == nil {
		if before.Mode()&os.ModeSymlink != 0 || !before.Mode().IsRegular() {
			return nil, fmt.Errorf("%w: lock file %q is not a regular file", ErrUnsafePath, name)
		}
	}

	f, err := root.OpenFile(name, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, fmt.Errorf("manifest: open lock file %q: %w", name, err)
	}
	after, afterErr := root.Lstat(name)
	opened, statErr := f.Stat()
	if afterErr != nil || statErr != nil ||
		after.Mode()&os.ModeSymlink != 0 ||
		!after.Mode().IsRegular() ||
		!opened.Mode().IsRegular() ||
		!os.SameFile(after, opened) ||
		(beforeErr == nil && !os.SameFile(before, after)) {
		_ = f.Close()
		return nil, fmt.Errorf("%w: lock file %q identity check failed", ErrUnsafePath, name)
	}
	return f, nil
}

func hashRegularInRoot(root *os.Root, dirFile *os.File, relPath string) (string, int64, error) {
	f, info, err := openRegularReadOnly(root, dirFile, relPath)
	if err != nil {
		return "", 0, err
	}
	defer func() { _ = f.Close() }()

	h := sha256.New()
	n, err := io.Copy(h, f)
	if err != nil {
		return "", 0, fmt.Errorf("manifest: read %q: %w", relPath, err)
	}
	if n != info.Size() {
		return "", 0, fmt.Errorf("%w: %q changed size during hash (read %d, stat %d)",
			ErrSizeMismatch, relPath, n, info.Size())
	}
	return hex.EncodeToString(h.Sum(nil)), n, nil
}

func verifyFileRefInRoot(root *os.Root, dirFile *os.File, ref fileRef) error {
	if err := ValidateRelativePath(ref.path); err != nil {
		return fmt.Errorf("%s: %w", ref.role, err)
	}
	f, info, err := openRegularReadOnly(root, dirFile, ref.path)
	if err != nil {
		return fmt.Errorf("%s: %w", ref.role, err)
	}
	defer func() { _ = f.Close() }()

	if info.Size() != ref.sizeBytes {
		return fmt.Errorf("%s (%q): %w: got %d, want %d",
			ref.role, ref.path, ErrSizeMismatch, info.Size(), ref.sizeBytes)
	}

	h := sha256.New()
	n, err := io.Copy(h, f)
	if err != nil {
		return fmt.Errorf("%s (%q): read: %w", ref.role, ref.path, err)
	}
	if n != ref.sizeBytes {
		return fmt.Errorf("%s (%q): %w: read %d bytes, want %d",
			ref.role, ref.path, ErrSizeMismatch, n, ref.sizeBytes)
	}
	actual := hex.EncodeToString(h.Sum(nil))
	if subtle.ConstantTimeCompare([]byte(actual), []byte(ref.sha256)) != 1 {
		return fmt.Errorf("%s (%q): %w: got %s, want %s",
			ref.role, ref.path, ErrChecksumMismatch, actual, ref.sha256)
	}
	return nil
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
	limited := io.LimitReader(f, maxBytes+1)
	data, err := io.ReadAll(limited)
	if err != nil {
		return nil, fmt.Errorf("manifest: read %q: %w", name, err)
	}
	if int64(len(data)) > maxBytes {
		return nil, fmt.Errorf("%w: %q exceeds limit %d", ErrCorruptManifest, name, maxBytes)
	}
	return data, nil
}

func writeFileAtomic(root *os.Root, dirFile *os.File, target string, data []byte, beforeRename func(tmpName string) error) (renamed bool, err error) {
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
	if err := tmp.Sync(); err != nil {
		return false, fmt.Errorf("manifest: fsync temp %q: %w", tmpName, err)
	}
	tmpClosed = true
	if err := tmp.Close(); err != nil {
		return false, fmt.Errorf("manifest: close temp %q: %w", tmpName, err)
	}
	if beforeRename != nil {
		if err := beforeRename(tmpName); err != nil {
			// Intentionally leave the temp file behind when a white-box test
			// simulates a crash before rename.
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

	if err := syncDirFile(dirFile); err != nil {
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

func parseCurrentPointer(data []byte) (uint64, error) {
	s := string(data)
	s = strings.TrimSuffix(s, "\n")
	s = strings.TrimSuffix(s, "\r")
	if s == "" || s[0] == '0' {
		return 0, fmt.Errorf("%w: invalid CURRENT pointer %q", ErrCorruptManifest, string(data))
	}
	gen, err := strconv.ParseUint(s, 10, 64)
	if err != nil || gen == 0 || strconv.FormatUint(gen, 10) != s {
		return 0, fmt.Errorf("%w: invalid CURRENT pointer %q", ErrCorruptManifest, string(data))
	}
	return gen, nil
}

func cleanOrphanTempFiles(root *os.Root, dirFile *os.File) (int, error) {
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
			return removed, fmt.Errorf("%w: orphaned temp entry %q is not a regular file", ErrUnsafePath, name)
		}
		if err := root.Remove(name); err != nil && !errors.Is(err, os.ErrNotExist) {
			return removed, fmt.Errorf("manifest: remove orphaned temp %q: %w", name, err)
		}
		removed++
	}
	if removed > 0 {
		if err := syncDirFile(dirFile); err != nil {
			return removed, fmt.Errorf("manifest: fsync directory after orphan cleanup: %w", err)
		}
	}
	return removed, nil
}

func verifyNoSymlinkParents(root *os.Root, relPath string) error {
	parts, err := splitSafeSegments(relPath)
	if err != nil {
		return err
	}
	for i := range len(parts) - 1 {
		prefix := strings.Join(parts[:i+1], "/")
		info, lerr := root.Lstat(prefix)
		if lerr != nil {
			if errors.Is(lerr, os.ErrNotExist) {
				return lerr
			}
			return fmt.Errorf("manifest: lstat parent %q: %w", prefix, lerr)
		}
		if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
			return fmt.Errorf("%w: parent %q is a symlink or non-directory", ErrUnsafePath, prefix)
		}
	}
	return nil
}

func removeRegularArtifact(root *os.Root, relPath string) (size int64, removed bool, err error) {
	if err := verifyNoSymlinkParents(root, relPath); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, false, nil
		}
		return 0, false, err
	}
	info, lerr := root.Lstat(relPath)
	if lerr != nil {
		if errors.Is(lerr, os.ErrNotExist) {
			return 0, false, nil
		}
		return 0, false, fmt.Errorf("manifest: lstat artifact %q for gc: %w", relPath, lerr)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return 0, false, fmt.Errorf("%w: refusing to gc non-regular path %q", ErrUnsafePath, relPath)
	}
	if err := root.Remove(relPath); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, false, nil
		}
		return 0, false, fmt.Errorf("manifest: remove artifact %q: %w", relPath, err)
	}
	if idx := strings.LastIndexByte(relPath, '/'); idx > 0 {
		parent := relPath[:idx]
		if d, derr := root.Open(parent); derr == nil {
			syncErr := syncDirFile(d)
			closeErr := d.Close()
			if syncErr != nil {
				return info.Size(), true, fmt.Errorf("manifest: fsync subdir %q: %w", parent, syncErr)
			}
			if closeErr != nil {
				return info.Size(), true, fmt.Errorf("manifest: close subdir %q: %w", parent, closeErr)
			}
		}
	}
	return info.Size(), true, nil
}

// errSimulatedCrash is used exclusively by white-box crash-recovery tests to
// halt publication mid-protocol without running defer cleanup of temp files.
var errSimulatedCrash = errors.New("manifest: simulated crash")
