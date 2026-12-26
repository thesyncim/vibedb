package raftstore

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

func openNamespace(path string) (string, string, string, *os.Root, os.FileInfo, error) {
	if path == "" {
		return "", "", "", nil, nil, fmt.Errorf("%w: empty WAL path", ErrInvalid)
	}
	absPath, err := filepath.Abs(path)
	if err != nil {
		return "", "", "", nil, nil, err
	}
	absPath = filepath.Clean(absPath)
	parentPath := filepath.Dir(absPath)
	base := filepath.Base(absPath)
	if base == "." || base == string(filepath.Separator) || base == "" {
		return "", "", "", nil, nil, fmt.Errorf("%w: invalid WAL leaf", ErrInvalid)
	}
	root, err := os.OpenRoot(parentPath)
	if err != nil {
		return "", "", "", nil, nil, err
	}
	directoryInfo, err := root.Stat(".")
	if err != nil || !directoryInfo.IsDir() {
		_ = root.Close()
		return "", "", "", nil, nil, fmt.Errorf("%w: invalid WAL parent", ErrNamespaceChanged)
	}
	return absPath, parentPath, base, root, directoryInfo, nil
}

func proveNamedFile(root *os.Root, parentPath string, directoryInfo os.FileInfo, base string, file *os.File, expectedSize int64) error {
	return proveNamedSizedFile(root, parentPath, directoryInfo, base, file, expectedSize)
}

func proveNamedSizedFile(root *os.Root, parentPath string, directoryInfo os.FileInfo, base string, file *os.File, expectedSize int64) error {
	if root == nil || directoryInfo == nil || file == nil {
		return ErrNamespaceChanged
	}
	pinnedDirectory, err := root.Stat(".")
	if err != nil || !os.SameFile(directoryInfo, pinnedDirectory) {
		return fmt.Errorf("%w: pinned parent changed", ErrNamespaceChanged)
	}
	pinnedEntry, err := root.Lstat(base)
	if err != nil || !pinnedEntry.Mode().IsRegular() {
		return fmt.Errorf("%w: pinned WAL leaf changed", ErrNamespaceChanged)
	}
	fileInfo, err := file.Stat()
	if err != nil || !os.SameFile(fileInfo, pinnedEntry) || fileInfo.Size() != expectedSize {
		return fmt.Errorf("%w: WAL descriptor no longer names leaf/capacity", ErrNamespaceChanged)
	}
	liveRoot, err := os.OpenRoot(parentPath)
	if err != nil {
		return fmt.Errorf("%w: reopen live parent: %v", ErrNamespaceChanged, err)
	}
	defer liveRoot.Close()
	liveDirectory, err := liveRoot.Stat(".")
	if err != nil || !os.SameFile(directoryInfo, liveDirectory) {
		return fmt.Errorf("%w: live parent path was rebound", ErrNamespaceChanged)
	}
	liveEntry, err := liveRoot.Lstat(base)
	if err != nil || !liveEntry.Mode().IsRegular() || !os.SameFile(fileInfo, liveEntry) {
		return fmt.Errorf("%w: live WAL leaf was replaced", ErrNamespaceChanged)
	}
	return nil
}

func writeExactAt(operations fileOps, file *os.File, data []byte, offset int64) error {
	written, err := operations.writeAt(file, data, offset)
	if err != nil {
		return err
	}
	if written != len(data) {
		return io.ErrShortWrite
	}
	return nil
}

func writeDurableExactAt(operations fileOps, file *os.File, data []byte, offset int64) error {
	if operations.durableWriteAt == nil {
		return ErrInvalid
	}
	written, err := operations.durableWriteAt(file, data, offset)
	if err != nil {
		return err
	}
	if written != len(data) {
		return io.ErrShortWrite
	}
	return nil
}

func recordDurabilityBarrier(operations fileOps, file *os.File) error {
	if operations.recordBarrier != nil {
		return operations.recordBarrier(file)
	}
	return syncReadyRecord(file)
}

func (store *Store) poisonNamespace(err error, unknown bool) {
	store.poisoned = errors.Join(ErrNamespaceChanged, err)
	store.poisonUnknown = unknown
	store.publishReadSnapshotLocked()
}

func (store *Store) proveCurrentNamespace() error {
	if store.options.ops.observeNamespaceProof != nil {
		store.options.ops.observeNamespaceProof()
	}
	if store.proofDirectory == nil {
		directory, err := store.root.Open(".")
		if err != nil {
			return fmt.Errorf("%w: pin WAL parent descriptor: %v", ErrNamespaceChanged, err)
		}
		store.proofDirectory = directory
	}
	if !cachedNULPathMatches(store.proofParentNUL, store.parentPath) {
		store.proofParentNUL = store.parentPath + "\x00"
	}
	if !cachedNULPathMatches(store.proofBaseNUL, store.base) {
		store.proofBaseNUL = store.base + "\x00"
	}
	return provePinnedNamedFile(
		store.proofDirectory, store.proofParentNUL, store.proofBaseNUL,
		store.file, store.options.maxFileBytes,
	)
}

func cachedNULPathMatches(cached, path string) bool {
	return len(cached) == len(path)+1 && cached[len(path)] == 0 && cached[:len(path)] == path
}
