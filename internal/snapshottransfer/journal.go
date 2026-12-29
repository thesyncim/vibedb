package snapshottransfer

import (
	"context"
	"encoding/hex"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sync"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/storeio"
)

type journalConfig[R any] struct {
	prefix          byte
	minBytes        int64
	maxBytes        int64
	maxLimit        int
	invalidErr      error
	missingErr      error
	conflictErr     error
	outcomeErr      error
	operation       func(R) [32]byte
	valid           func(R) bool
	revision        func(R) uint64
	checkTransition func(found bool, current, next R) bool
	append          func([]byte, R) ([]byte, error)
	open            func([]byte) (R, error)
}

type fileJournal[R any] struct {
	cfg        journalConfig[R]
	mu         sync.Mutex
	root       *os.Root
	lock       *os.File
	maxRecords int
	recordIdx  bytemap.Table[int]
	records    []R
	scratch    []byte
	closed     bool
}

func openFileJournal[R any](path string, maxRecords int, cfg journalConfig[R]) (fileJournal[R], error) {
	if path == "" || maxRecords <= 0 || maxRecords > cfg.maxLimit {
		return fileJournal[R]{}, ErrBound
	}
	path = filepath.Clean(path)
	if err := os.MkdirAll(path, 0o700); err != nil {
		return fileJournal[R]{}, err
	}
	info, err := os.Lstat(path)
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return fileJournal[R]{}, errors.Join(cfg.invalidErr, err)
	}
	root, err := os.OpenRoot(path)
	if err != nil {
		return fileJournal[R]{}, err
	}
	lock, err := openRegularWithErr(root, "journal.lock", os.O_RDWR|os.O_CREATE, 0o600, true, cfg.invalidErr)
	if err != nil {
		_ = root.Close()
		return fileJournal[R]{}, err
	}
	if err = storeio.LockWriter(lock); err != nil {
		_ = lock.Close()
		_ = root.Close()
		return fileJournal[R]{}, err
	}
	j := fileJournal[R]{
		cfg: cfg, root: root, lock: lock, maxRecords: maxRecords,
		records: make([]R, 0, maxRecords),
		scratch: make([]byte, 0, int(cfg.maxBytes)),
	}
	j.recordIdx.Reserve(maxRecords)
	if err = j.recover(); err != nil {
		_ = j.Close()
		return fileJournal[R]{}, err
	}
	return j, nil
}

func (j *fileJournal[R]) read(ctx context.Context, operation [32]byte) (R, error) {
	var zero R
	if j == nil || ctx == nil || operation == ([32]byte{}) {
		return zero, j.cfg.invalidErr
	}
	if cause := context.Cause(ctx); cause != nil {
		return zero, cause
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.closed {
		return zero, j.cfg.invalidErr
	}
	idx, found := j.recordIdx.Get(operation[:])
	if !found {
		return zero, j.cfg.missingErr
	}
	return j.records[idx], nil
}

func (j *fileJournal[R]) publish(ctx context.Context, expected uint64, record R) error {
	if j == nil || ctx == nil || !j.cfg.valid(record) {
		return j.cfg.invalidErr
	}
	if cause := context.Cause(ctx); cause != nil {
		return cause
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.closed {
		return j.cfg.invalidErr
	}
	operation := j.cfg.operation(record)
	idx, found := j.recordIdx.Get(operation[:])
	var current R
	if found {
		current = j.records[idx]
	}
	if expected == 0 && found || expected != 0 && (!found || j.cfg.revision(current) != expected) {
		return j.cfg.conflictErr
	}
	if j.cfg.checkTransition != nil && !j.cfg.checkTransition(found, current, record) {
		return j.cfg.conflictErr
	}
	if !found && len(j.records) == j.maxRecords {
		return ErrBound
	}
	encoded, err := j.cfg.append(j.scratch[:0], record)
	if err != nil {
		return err
	}
	if err = writeJournalRecordAtomic(j.root, journalRecordName(j.cfg.prefix, operation), encoded, j.cfg.invalidErr, j.cfg.outcomeErr); err != nil {
		return err
	}
	if found {
		j.records[idx] = record
	} else {
		j.recordIdx.Put(operation[:], len(j.records))
		j.records = append(j.records, record)
	}
	if err = syncRoot(j.root); err != nil {
		return errors.Join(j.cfg.outcomeErr, err)
	}
	return nil
}

func (j *fileJournal[R]) Close() error {
	if j == nil {
		return nil
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.closed {
		return nil
	}
	j.closed = true
	err := errors.Join(storeio.UnlockWriter(j.lock), j.lock.Close(), j.root.Close())
	_ = j.recordIdx.Close()
	j.lock, j.root, j.records, j.scratch = nil, nil, nil, nil
	return err
}

func (j *fileJournal[R]) recover() error {
	entries, err := fs.ReadDir(j.root.FS(), ".")
	if err != nil {
		return err
	}
	removedTemporary := false
	for _, entry := range entries {
		name := entry.Name()
		if name == "journal.lock" {
			continue
		}
		if _, temporary := openJournalTempName(j.cfg.prefix, name); temporary {
			if entry.Type()&fs.ModeType != 0 {
				return j.cfg.invalidErr
			}
			if err = j.root.Remove(name); err != nil {
				return err
			}
			removedTemporary = true
			continue
		}
		operation, ok := openJournalRecordName(j.cfg.prefix, name)
		if !ok || entry.Type()&fs.ModeType != 0 || len(j.records) == j.maxRecords {
			return j.cfg.invalidErr
		}
		file, openErr := openRegularWithErr(j.root, name, os.O_RDONLY, 0, true, j.cfg.invalidErr)
		if openErr != nil {
			return openErr
		}
		info, statErr := file.Stat()
		if statErr != nil || info.Size() < j.cfg.minBytes || info.Size() > j.cfg.maxBytes {
			_ = file.Close()
			return errors.Join(j.cfg.invalidErr, statErr)
		}
		raw := make([]byte, int(info.Size()))
		_, readErr := io.ReadFull(file, raw)
		closeErr := file.Close()
		if readErr != nil || closeErr != nil {
			return errors.Join(readErr, closeErr)
		}
		record, decodeErr := j.cfg.open(raw)
		if decodeErr != nil || j.cfg.operation(record) != operation {
			return errors.Join(j.cfg.invalidErr, decodeErr)
		}
		if j.recordIdx.Has(operation[:]) {
			return j.cfg.invalidErr
		}
		j.recordIdx.Put(operation[:], len(j.records))
		j.records = append(j.records, record)
	}
	if removedTemporary {
		return syncRoot(j.root)
	}
	return nil
}

func journalRecordName(prefix byte, operation [32]byte) string {
	return prefixedArtifactName(prefix, operation)
}

func openJournalRecordName(prefix byte, name string) ([32]byte, bool) {
	var operation [32]byte
	if len(name) != 66 || name[0] != prefix || name[1] != '-' {
		return operation, false
	}
	decoded, err := hex.Decode(operation[:], []byte(name[2:]))
	return operation, err == nil && decoded == len(operation) && operation != ([32]byte{}) &&
		journalRecordName(prefix, operation) == name
}

func openJournalTempName(prefix byte, name string) ([32]byte, bool) {
	if len(name) != 71 || name[0] != '.' || name[67:] != ".tmp" {
		return [32]byte{}, false
	}
	return openJournalRecordName(prefix, name[1:67])
}

func writeJournalRecordAtomic(root *os.Root, name string, raw []byte, invalidErr, outcomeErr error) error {
	temporary := "." + name + ".tmp"
	file, err := root.OpenFile(temporary, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if errors.Is(err, os.ErrExist) {
		info, statErr := root.Lstat(temporary)
		if statErr != nil || !info.Mode().IsRegular() {
			return errors.Join(invalidErr, statErr)
		}
		if removeErr := root.Remove(temporary); removeErr != nil {
			return errors.Join(outcomeErr, err, removeErr)
		}
		file, err = root.OpenFile(temporary, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	}
	if err != nil {
		return err
	}
	renamed := false
	defer func() {
		_ = file.Close()
		if !renamed {
			_ = root.Remove(temporary)
		}
	}()
	if err = writeFull(file, raw); err == nil {
		err = file.Sync()
	}
	if closeErr := file.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	if err = root.Rename(temporary, name); err != nil {
		return err
	}
	renamed = true
	return nil
}
