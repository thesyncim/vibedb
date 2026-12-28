package nodecontrol

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibejson"
)

// FileJournal is a crash-safe local journal. Every record is canonical JSON,
// written to a synced temporary inode, renamed into place, then followed by a
// directory sync. The lock also serializes two node-control servers sharing a
// root in one process.
type FileJournal struct {
	mu   sync.Mutex
	root string
	lock *os.File
}

func NewFileJournal(root string) (*FileJournal, error) {
	if root == "" || !filepath.IsAbs(root) || filepath.Clean(root) != root || root == string(filepath.Separator) {
		return nil, ErrControl
	}
	if err := os.MkdirAll(root, 0o700); err != nil {
		return nil, err
	}
	info, err := os.Lstat(root)
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return nil, ErrControl
	}
	lock, err := os.OpenFile(filepath.Join(root, ".lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err = storeio.LockWriter(lock); err != nil {
		_ = lock.Close()
		return nil, errors.Join(ErrConflict, err)
	}
	return &FileJournal{root: root, lock: lock}, nil
}

// Close releases the process and OS writer lease held for the journal root.
// A node supervisor should close it after stopping the authenticated service.
func (journal *FileJournal) Close() error {
	if journal == nil {
		return nil
	}
	journal.mu.Lock()
	defer journal.mu.Unlock()
	if journal.lock == nil {
		return nil
	}
	err := storeio.UnlockWriter(journal.lock)
	closeErr := journal.lock.Close()
	journal.lock = nil
	return errors.Join(err, closeErr)
}

func (journal *FileJournal) path(intentID [32]byte) string {
	return filepath.Join(journal.root, fmt.Sprintf("%x.state", intentID[:]))
}

func (journal *FileJournal) Read(ctx context.Context, intentID [32]byte) (Record, error) {
	if journal == nil || ctx == nil || intentID == ([32]byte{}) {
		return Record{}, ErrControl
	}
	if err := context.Cause(ctx); err != nil {
		return Record{}, err
	}
	journal.mu.Lock()
	defer journal.mu.Unlock()
	return journal.readLocked(ctx, intentID)
}

func (journal *FileJournal) readLocked(ctx context.Context, intentID [32]byte) (Record, error) {
	if journal.lock == nil {
		return Record{}, errors.Join(ErrControl, os.ErrClosed)
	}
	path := journal.path(intentID)
	linkInfo, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return Record{}, ErrMissing
	}
	if err != nil {
		return Record{}, err
	}
	if !linkInfo.Mode().IsRegular() {
		return Record{}, ErrJournalCorrupt
	}
	file, err := os.Open(path)
	if err != nil {
		return Record{}, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || !os.SameFile(linkInfo, info) || info.Size() <= 0 || info.Size() > MaxJournalBytes {
		return Record{}, ErrJournalCorrupt
	}
	raw := make([]byte, int(info.Size()))
	if _, err = io.ReadFull(file, raw); err != nil {
		return Record{}, ErrJournalCorrupt
	}
	var extra [1]byte
	if count, readErr := file.Read(extra[:]); count != 0 || !errors.Is(readErr, io.EOF) {
		return Record{}, ErrJournalCorrupt
	}
	var record Record
	if err = vibejson.Unmarshal(raw, &record); err != nil || !record.valid() || record.IntentID != intentID {
		return Record{}, errors.Join(ErrJournalCorrupt, err)
	}
	canonical, err := vibejson.Marshal(&record)
	if err != nil || !bytes.Equal(canonical, raw) {
		return Record{}, errors.Join(ErrJournalCorrupt, err)
	}
	return record, nil
}

func (journal *FileJournal) Publish(ctx context.Context, expected uint64, desired Record) error {
	if journal == nil || ctx == nil || !desired.valid() || (expected == 0 && desired.Revision != 1) ||
		(expected != 0 && desired.Revision != expected+1) {
		return ErrControl
	}
	if err := context.Cause(ctx); err != nil {
		return err
	}
	journal.mu.Lock()
	defer journal.mu.Unlock()
	current, err := journal.readLocked(ctx, desired.IntentID)
	if errors.Is(err, ErrMissing) {
		if expected != 0 {
			return ErrConflict
		}
	} else if err != nil {
		return err
	} else if expected == 0 || current.Revision != expected {
		return ErrConflict
	}
	if expected != 0 && !validTransition(current, desired) {
		return ErrConflict
	}
	raw, err := vibejson.Marshal(&desired)
	if err != nil || len(raw) > MaxJournalBytes {
		return errors.Join(ErrControl, err)
	}
	temporary, err := os.CreateTemp(journal.root, ".nodecontrol-*.tmp")
	if err != nil {
		return err
	}
	temporaryName := temporary.Name()
	defer os.Remove(temporaryName)
	if err = temporary.Chmod(0o600); err == nil {
		_, err = temporary.Write(raw)
	}
	if err == nil {
		err = temporary.Sync()
	}
	if closeErr := temporary.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	if err = os.Rename(temporaryName, journal.path(desired.IntentID)); err != nil {
		return errors.Join(ErrOutcomeUnknown, err)
	}
	if err = syncDirectory(journal.root); err != nil {
		return errors.Join(ErrOutcomeUnknown, err)
	}
	return nil
}

func syncDirectory(path string) error {
	directory, err := os.Open(path)
	if err != nil {
		return err
	}
	err = directory.Sync()
	closeErr := directory.Close()
	return errors.Join(err, closeErr)
}

// MemoryJournal is a bounded test and single-process implementation. It keeps
// the same CAS semantics as FileJournal and is useful for embedding a journal
// in a supervisor that already owns durable storage.
type MemoryJournal struct {
	mu      sync.Mutex
	records map[[32]byte]Record
	max     int
}

func NewMemoryJournal() *MemoryJournal {
	return NewMemoryJournalWithLimit(maxOperationStripes)
}

func NewMemoryJournalWithLimit(maxRecords int) *MemoryJournal {
	if maxRecords <= 0 {
		maxRecords = maxOperationStripes
	}
	return &MemoryJournal{records: make(map[[32]byte]Record), max: maxRecords}
}

func (journal *MemoryJournal) Read(ctx context.Context, intentID [32]byte) (Record, error) {
	if journal == nil || ctx == nil || intentID == ([32]byte{}) {
		return Record{}, ErrControl
	}
	if err := context.Cause(ctx); err != nil {
		return Record{}, err
	}
	journal.mu.Lock()
	defer journal.mu.Unlock()
	record, found := journal.records[intentID]
	if !found {
		return Record{}, ErrMissing
	}
	return record, nil
}

func (journal *MemoryJournal) Publish(ctx context.Context, expected uint64, desired Record) error {
	if journal == nil || ctx == nil || !desired.valid() {
		return ErrControl
	}
	if err := context.Cause(ctx); err != nil {
		return err
	}
	journal.mu.Lock()
	defer journal.mu.Unlock()
	current, found := journal.records[desired.IntentID]
	if !found {
		if expected != 0 || desired.Revision != 1 {
			return ErrConflict
		}
		if journal.max > 0 && len(journal.records) >= journal.max {
			return ErrBound
		}
	} else if current.Revision != expected || desired.Revision != expected+1 {
		return ErrConflict
	}
	if found && !validTransition(current, desired) {
		return ErrConflict
	}
	journal.records[desired.IntentID] = desired
	return nil
}
