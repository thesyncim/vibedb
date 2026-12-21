package gateway

import (
	"context"
	"errors"
	"slices"
	"strings"

	"github.com/thesyncim/vibejson"
)

// KeyedSequenceStore keeps every sequence in its own linearizable record so
// each block reservation is one compare-and-swap of one small row. Every
// gateway that shares the store hands out disjoint values: a reservation
// succeeds only against the exact record it was computed from.
type KeyedSequenceStore interface {
	// LoadSequence returns the live record, or found=false when the name is
	// absent or dropped.
	LoadSequence(ctx context.Context, name string) (rec ClusterSequenceRecord, found bool, err error)
	// SwapSequence replaces prior with next. A nil prior creates the record
	// over an absent or dropped name; a nil next drops it. Applied is false
	// when the stored record differs from prior.
	SwapSequence(ctx context.Context, name string, prior, next *ClusterSequenceRecord) (stored ClusterSequenceRecord, applied bool, err error)
	// ListSequences returns every live record in name order.
	ListSequences(ctx context.Context) ([]ClusterSequenceRecord, error)
}

const (
	sequenceStorePrefix    = "\x00sequence/"
	sequenceDirectoryName  = "\x00sequence-directory"
	sequenceRecordVersion  = 1
	maxSequenceDirectoryOp = 64
)

// sequenceDocument is the canonical stored form. Field order is fixed, so
// equal records encode to equal bytes and the encoding doubles as the
// compare-and-swap witness.
type sequenceDocument struct {
	Version    uint8
	Name       string
	Dropped    bool
	DataType   string
	Increment  int64
	MinValue   int64
	MaxValue   int64
	Start      int64
	Cache      int64
	Cycle      bool
	LastValue  int64
	IsCalled   bool
	Generation uint64
}

func encodeSequenceDocument(rec ClusterSequenceRecord, dropped bool) ([]byte, error) {
	doc := sequenceDocument{Version: sequenceRecordVersion, Name: rec.Name, Dropped: dropped, Generation: rec.Generation}
	if !dropped {
		doc.DataType, doc.Increment, doc.MinValue, doc.MaxValue = rec.DataType, rec.Increment, rec.MinValue, rec.MaxValue
		doc.Start, doc.Cache, doc.Cycle, doc.LastValue, doc.IsCalled = rec.Start, rec.Cache, rec.Cycle, rec.LastValue, rec.IsCalled
	}
	return vibejson.Marshal(&doc)
}

func decodeSequenceDocument(name string, raw []byte) (ClusterSequenceRecord, bool, error) {
	var doc sequenceDocument
	if vibejson.Unmarshal(raw, &doc) != nil || doc.Version != sequenceRecordVersion || doc.Name != name {
		return ClusterSequenceRecord{}, false, ErrReplicatedCatalog
	}
	rec := ClusterSequenceRecord{Name: doc.Name, DataType: doc.DataType, Increment: doc.Increment, MinValue: doc.MinValue,
		MaxValue: doc.MaxValue, Start: doc.Start, Cache: doc.Cache, Cycle: doc.Cycle, LastValue: doc.LastValue,
		IsCalled: doc.IsCalled, Generation: doc.Generation}
	if !doc.Dropped {
		if err := validateClusterSequenceRecord(rec); err != nil {
			return ClusterSequenceRecord{}, false, errors.Join(ErrReplicatedCatalog, err)
		}
	}
	return rec, doc.Dropped, nil
}

// ReplicatedSequenceStore stores sequences in the RF3 catalog group, next to
// procedures, so a sequence survives the loss of any gateway or node.
type ReplicatedSequenceStore struct {
	Authority *ReplicatedCatalogAuthority
}

var _ KeyedSequenceStore = ReplicatedSequenceStore{}

func (s ReplicatedSequenceStore) LoadSequence(ctx context.Context, name string) (ClusterSequenceRecord, bool, error) {
	raw, err := s.Authority.LoadProcedure(ctx, sequenceStorePrefix+name)
	if err != nil || raw == nil {
		return ClusterSequenceRecord{}, false, err
	}
	rec, dropped, err := decodeSequenceDocument(name, raw)
	return rec, err == nil && !dropped, err
}

func (s ReplicatedSequenceStore) SwapSequence(ctx context.Context, name string, prior, next *ClusterSequenceRecord) (ClusterSequenceRecord, bool, error) {
	key := sequenceStorePrefix + name
	if name == "" || strings.IndexByte(name, 0) >= 0 || prior == nil && next == nil ||
		prior != nil && prior.Name != name || next != nil && next.Name != name {
		return ClusterSequenceRecord{}, false, ErrMalformedRequest
	}
	var old []byte
	var stored ClusterSequenceRecord
	if prior == nil {
		// Creation may replace only an absent name or a tombstone, and
		// takes a generation above every earlier incarnation.
		current, err := s.Authority.LoadProcedure(ctx, key)
		if err != nil {
			return stored, false, err
		}
		stored = *next
		if current != nil {
			rec, dropped, err := decodeSequenceDocument(name, current)
			if err != nil {
				return stored, false, err
			}
			if !dropped {
				return rec, false, nil
			}
			stored.Generation = max(stored.Generation, rec.Generation+1)
			old = current
		}
	} else {
		// Compare against the bytes the catalog holds, not a re-encoding of
		// prior: the replicated catalog stores documents in canonical form,
		// so a re-encoded record never matches its digest and every
		// reservation would report a conflict.
		current, err := s.Authority.LoadProcedure(ctx, key)
		if err != nil {
			return stored, false, err
		}
		if current == nil {
			return stored, false, nil
		}
		rec, dropped, err := decodeSequenceDocument(name, current)
		if err != nil {
			return stored, false, err
		}
		if dropped || rec != *prior {
			return rec, false, nil
		}
		old = current
	}
	var raw []byte
	var err error
	if next == nil {
		stored = *prior
		stored.Generation++
		raw, err = encodeSequenceDocument(stored, true)
	} else {
		if prior != nil {
			stored = *next
		}
		raw, err = encodeSequenceDocument(stored, false)
	}
	if err != nil {
		return stored, false, err
	}
	applied, err := s.Authority.SwapProcedure(ctx, key, old, raw)
	if err != nil || !applied {
		return stored, false, err
	}
	// The directory only serves listings. A crash between the record and the
	// directory leaves a usable but unlisted sequence that the next CREATE of
	// the same name relists.
	return stored, true, s.updateDirectory(ctx, name, next != nil)
}

func (s ReplicatedSequenceStore) ensureListed(ctx context.Context, name string) error {
	return s.updateDirectory(ctx, name, true)
}

func (s ReplicatedSequenceStore) loadDirectory(ctx context.Context) ([]byte, []string, error) {
	raw, err := s.Authority.LoadProcedure(ctx, sequenceDirectoryName)
	if err != nil || raw == nil {
		return nil, nil, err
	}
	var names []string
	if vibejson.Unmarshal(raw, &names) != nil || !slices.IsSorted(names) || len(names) > maxClusterSequences*2 {
		return nil, nil, ErrReplicatedCatalog
	}
	return raw, names, nil
}

func (s ReplicatedSequenceStore) updateDirectory(ctx context.Context, name string, present bool) error {
	for range maxSequenceDirectoryOp {
		old, names, err := s.loadDirectory(ctx)
		if err != nil {
			return err
		}
		i, found := slices.BinarySearch(names, name)
		if found == present {
			return nil
		}
		if present {
			names = slices.Insert(names, i, name)
		} else {
			names = slices.Delete(names, i, i+1)
		}
		raw, err := vibejson.Marshal(&names)
		if err != nil {
			return err
		}
		if applied, err := s.Authority.SwapProcedure(ctx, sequenceDirectoryName, old, raw); err != nil || applied {
			return err
		}
	}
	return ErrSequenceStoreConflict
}

func (s ReplicatedSequenceStore) ListSequences(ctx context.Context) ([]ClusterSequenceRecord, error) {
	_, names, err := s.loadDirectory(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]ClusterSequenceRecord, 0, len(names))
	for _, name := range names {
		rec, found, err := s.LoadSequence(ctx, name)
		if err != nil {
			return nil, err
		}
		if found {
			out = append(out, rec)
		}
	}
	return out, nil
}

// Load and Save let the keyed store satisfy DistributedSequenceStore. The
// manager never calls Save on a keyed store.
func (s ReplicatedSequenceStore) Load(ctx context.Context) ([]ClusterSequenceRecord, error) {
	return s.ListSequences(ctx)
}

func (s ReplicatedSequenceStore) Save(context.Context, []ClusterSequenceRecord) error {
	return ErrMalformedRequest
}
