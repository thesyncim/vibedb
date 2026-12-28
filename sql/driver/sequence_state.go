package driver

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sync"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/pageio"
	"github.com/thesyncim/vibedb/internal/sequence"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
)

// sequenceMeta is a sequence's definition in the SQL catalog, with its
// position when that definition was written. The state file holds newer
// positions of the same Version.
type sequenceMeta = sequence.State

// sequenceLogAhead matches PostgreSQL's SEQ_LOG_VALS: one write of the state
// file reserves at least this many values.
const sequenceLogAhead = 32

const maxSequenceStateFileBytes = 4 << 20

type seqStateEntry struct {
	PersistedValue int64
	IsCalled       bool
	Generation     uint64
}

type seqStateFileVibe struct {
	entries bytemap.Table[seqStateEntry]
}

var seqStateEntryFields = vibejson.MakeFieldSet("persisted_value", "is_called", "generation")

var seqStateVibeDecoder = sync.OnceValue(func() vibejson.Decoder[seqStateFileVibe] {
	dec, err := vibejson.CompileDecoder[seqStateFileVibe](vibejson.DecoderOptions{
		MaxDepth:      4,
		CaseSensitive: true,
		Replace:       true,
	})
	if err != nil {
		panic("driver: compile sequence state decoder: " + err.Error())
	}
	return dec
})

var seqStateVibeEncoder = sync.OnceValue(func() vibejson.Encoder[seqStateFileVibe] {
	enc, err := vibejson.CompileEncoder[seqStateFileVibe](vibejson.EncoderOptions{})
	if err != nil {
		panic("driver: compile sequence state encoder: " + err.Error())
	}
	return enc
})

func (m *seqStateFileVibe) MarshalVibeJSON(w vibejson.TrustedAppender) vibejson.TrustedAppender {
	w = w.RawByteUnchecked('{')
	var stackNames [8]string
	names := stackNames[:0]
	if n := m.entries.Len(); n > len(stackNames) {
		names = make([]string, 0, n)
	}
	m.entries.Iterate(func(key []byte, _ seqStateEntry) bool {
		names = append(names, string(key))
		return true
	})
	slices.Sort(names)
	for i, name := range names {
		if i != 0 {
			w = w.RawByteUnchecked(',')
		}
		e, _ := m.entries.GetString(name)
		w = w.String(name).RawUnchecked(`:{"persisted_value":`).Int(e.PersistedValue)
		if e.IsCalled {
			w = w.RawUnchecked(`,"is_called":true`)
		}
		if e.Generation != 0 {
			w = w.RawUnchecked(`,"generation":`).Uint(e.Generation)
		}
		w = w.RawByteUnchecked('}')
	}
	return w.RawByteUnchecked('}')
}

func (m *seqStateFileVibe) UnmarshalVibeJSON(c vibejson.DecodeCursor) (vibejson.DecodeCursor, error) {
	if err := c.BeginObject("SQL sequence state"); err != nil {
		return c, errors.New("vibedb: SQL sequence state must be a JSON object")
	}
	var decoded bytemap.Table[seqStateEntry]
	for first := true; ; first = false {
		name, ok, err := c.NextField(first)
		if err != nil {
			return c, err
		}
		if !ok {
			break
		}
		if !decoded.HasString(name) {
			if err := checkCatalogSequenceCount(decoded.Len() + 1); err != nil {
				return c, err
			}
		}
		var entry seqStateEntry
		if err := decodeSeqStateEntry(&c, &entry); err != nil {
			return c, fmt.Errorf("sequence %q state: %w", name, err)
		}
		decoded.PutString(name, entry)
	}
	m.entries = decoded
	return c, nil
}

func decodeSeqStateEntry(c *vibejson.DecodeCursor, dst *seqStateEntry) error {
	if err := c.BeginObject("sequence state entry"); err != nil {
		return errors.New("vibedb: sequence state entry must be a JSON object")
	}
	var decoded seqStateEntry
	var seen uint64
	for first := true; ; first = false {
		name, ok, err := c.NextField(first)
		if err != nil {
			return err
		}
		if !ok {
			break
		}
		idx, known := seqStateEntryFields.Lookup(name, true)
		if !known {
			return unknownCatalogMember("sequence state", name)
		}
		if err := markCatalogField(&seen, idx, "sequence state", name); err != nil {
			return err
		}
		switch idx {
		case 0:
			err = c.Int(&decoded.PersistedValue)
		case 1:
			err = c.Bool(&decoded.IsCalled)
		case 2:
			err = c.Uint(&decoded.Generation)
		}
		if err != nil {
			return err
		}
	}
	*dst = decoded
	return nil
}

func (d *database) sequenceStatePath() string {
	return d.path + ".sequences"
}

func readSequenceStateFile(path string) ([]byte, bool, error) {
	file, err := os.Open(path)
	if os.IsNotExist(err) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("vibedb: read SQL sequence state: %w", err)
	}
	info, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, false, fmt.Errorf("vibedb: read SQL sequence state: %w", err)
	}
	if info.Size() > maxSequenceStateFileBytes {
		_ = file.Close()
		return nil, false, fmt.Errorf("vibedb: SQL sequence state file exceeds %d bytes", maxSequenceStateFileBytes)
	}
	raw, readErr := io.ReadAll(io.LimitReader(file, maxSequenceStateFileBytes+1))
	closeErr := file.Close()
	if readErr != nil {
		return nil, false, fmt.Errorf("vibedb: read SQL sequence state: %w", readErr)
	}
	if closeErr != nil {
		return nil, false, fmt.Errorf("vibedb: read SQL sequence state: %w", closeErr)
	}
	if len(raw) > maxSequenceStateFileBytes {
		return nil, false, fmt.Errorf("vibedb: SQL sequence state file exceeds %d bytes", maxSequenceStateFileBytes)
	}
	payload, err := unwrapSequenceEnvelope(raw)
	if err != nil {
		return nil, false, fmt.Errorf("vibedb: read SQL sequence state %s: %w", path, err)
	}
	return payload, true, nil
}

// loadSequenceCatalog opens the catalog's sequences at their latest stored
// position.
func (d *database) loadSequenceCatalog() error {
	payload, exists, err := readSequenceStateFile(d.sequenceStatePath())
	if err != nil {
		return err
	}
	var disk seqStateFileVibe
	if exists {
		if err := seqStateVibeDecoder().Decode(payload, &disk); err != nil {
			return fmt.Errorf("vibedb: decode SQL sequence state: %w", err)
		}
	}
	for name, meta := range d.catalog.Sequences.all {
		if meta == nil {
			return fmt.Errorf("vibedb: SQL sequence %q has null catalog metadata", name)
		}
		meta.ID = sequence.NewID()
		state := *meta
		if entry, ok := disk.entries.GetString(name); ok && entry.Generation == meta.Version {
			state.Last, state.Called = entry.PersistedValue, entry.IsCalled
			d.seqPersisted.PutString(name, entry)
		}
		if err := state.Validate(name); err != nil {
			return err
		}
		d.sequences.PutString(name, sequence.New(name, state, sequenceFile{d}))
	}
	return nil
}

// sequenceFile stores positions in the database's sequence state file.
type sequenceFile struct{ d *database }

func (sequenceFile) Ahead() int64 { return sequenceLogAhead }

func (f sequenceFile) Swap(_ context.Context, name string, _, next sequence.State) (sequence.State, bool, bool, error) {
	err := f.d.persistSequenceEntry(name, seqStateEntry{next.Last, next.Called, next.Version})
	return next, err == nil, true, err
}

// persistSequenceStateLocked writes d.seqPersisted atomically via temp+fsync+rename+dirsync.
// Caller must hold d.seqPersistMu.
func (d *database) persistSequenceStateLocked() error {
	path := d.sequenceStatePath()
	if d.seqPersisted.Len() == 0 {
		if err := os.Remove(path); err != nil {
			if os.IsNotExist(err) {
				return nil
			}
			return err
		}
		if err := d.directorySync(filepath.Dir(path)); err != nil {
			return fmt.Errorf("%w: sync SQL sequence state directory: %w", durable.ErrCommitOutcomeUnknown, err)
		}
		return nil
	}
	v := seqStateFileVibe{entries: d.seqPersisted}
	payload, err := seqStateVibeEncoder().AppendJSON(make([]byte, 0, d.seqPersisted.Len()*96+8), &v)
	if err != nil {
		return err
	}
	raw := wrapSequenceEnvelope(payload)
	if len(raw) > maxSequenceStateFileBytes {
		return fmt.Errorf("vibedb: SQL sequence state file exceeds %d bytes", maxSequenceStateFileBytes)
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	ok := false
	defer func() {
		_ = tmp.Close()
		if !ok {
			_ = os.Remove(tmpName)
		}
	}()
	if err := tmp.Chmod(0o600); err != nil {
		return err
	}
	if _, err := tmp.Write(raw); err != nil {
		return err
	}
	if err := pageio.DataSync(tmp); err != nil {
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := replaceCatalogFile(tmpName, path); err != nil {
		return err
	}
	ok = true
	if err := d.directorySync(filepath.Dir(path)); err != nil {
		return fmt.Errorf("%w: sync SQL sequence state directory: %w", durable.ErrCommitOutcomeUnknown, err)
	}
	return nil
}

func (d *database) persistSequenceEntry(name string, entry seqStateEntry) error {
	d.seqPersistMu.Lock()
	defer d.seqPersistMu.Unlock()
	prev, hadPrev := d.seqPersisted.PutString(name, entry)
	if err := d.persistSequenceStateLocked(); err != nil {
		if hadPrev {
			d.seqPersisted.PutString(name, prev)
		} else {
			d.seqPersisted.DeleteString(name)
		}
		return err
	}
	return nil
}

func (d *database) deletePersistedSequenceEntries(names []string) error {
	if len(names) == 0 {
		return nil
	}
	d.seqPersistMu.Lock()
	defer d.seqPersistMu.Unlock()
	changed := false
	for _, name := range names {
		if _, deleted := d.seqPersisted.DeleteString(name); deleted {
			changed = true
		}
	}
	if !changed {
		return nil
	}
	return d.persistSequenceStateLocked()
}
