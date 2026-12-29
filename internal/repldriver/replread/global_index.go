package replread

import (
	"bytes"
	"context"
	"fmt"
	"strconv"

	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	jsondoc "github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibejson/x/jsoncmp"
)

// AppendGlobalIndexMarker appends the canonical [indexID,incarnation] marker JSON.
func AppendGlobalIndexMarker(dst []byte, indexID, incarnation uint64) []byte {
	dst = append(dst, '[')
	dst = strconv.AppendUint(dst, indexID, 10)
	dst = append(dst, ',')
	dst = strconv.AppendUint(dst, incarnation, 10)
	return append(dst, ']')
}

// GlobalIndexMutation describes one byte-native global index write.
type GlobalIndexMutation struct {
	Relation     string
	IndexID      uint64
	Incarnation  uint64
	EntryKey     []byte
	Value        []byte
	LocatorCount uint8
	Unique       bool
	Remove       bool
}

// GlobalIndexStagedEntry is one resolved entry ready for staging in a transaction.
type GlobalIndexStagedEntry struct {
	Key      string
	Document []byte
	Remove   bool
	Existed  bool
}

// GlobalIndexWriteHost adapts a transaction table state for ApplyGlobalIndexMutation.
type GlobalIndexWriteHost interface {
	ValidateTarget() (maxKeyBytes int, err error)
	TrackSerializablePointRead(key string)
	AppendRaw(dst []byte, key string) ([]byte, bool, error)
	PointRaw() []byte
	SetPointRaw(buf []byte)
	AdmitStaged(relation string, staged []GlobalIndexStagedEntry) error
	ApplyResolved(staged []GlobalIndexStagedEntry) error
	Checkpoint(ctx context.Context) error
	Errors() Errors
}

// ApplyGlobalIndexMutation validates the incarnation marker, checks unique/stale
// conflicts, admits batch limits, and applies staged mutations to host.
func ApplyGlobalIndexMutation(
	ctx context.Context,
	host GlobalIndexWriteHost,
	m GlobalIndexMutation,
) (changed bool, err error) {
	errs := host.Errors()
	if m.Relation == "" || m.IndexID == 0 || m.Incarnation == 0 ||
		len(m.EntryKey) == 0 || m.EntryKey[0] == 0 ||
		m.LocatorCount == 0 || m.LocatorCount > 8 {
		return false, ErrGlobalIndexRelation
	}
	maxKeyBytes, err := host.ValidateTarget()
	if err != nil {
		return false, err
	}
	if len(m.EntryKey) > maxKeyBytes {
		return false, durable.ErrKeyTooLarge
	}
	if err := ValidateGlobalIndexLocator(m.Value, m.LocatorCount); err != nil {
		return false, err
	}

	var markerStorage [43]byte
	marker := AppendGlobalIndexMarker(markerStorage[:0], m.IndexID, m.Incarnation)

	var stagedStorage [2]GlobalIndexStagedEntry
	staged := stagedStorage[:0]
	host.TrackSerializablePointRead(GlobalIndexMarkerKey)
	scratch, markerFound, lookupErr := host.AppendRaw(host.PointRaw()[:0], GlobalIndexMarkerKey)
	if lookupErr != nil {
		host.SetPointRaw(scratch[:0])
		return false, lookupErr
	}
	if markerFound {
		if !bytes.Equal(scratch, marker) {
			host.SetPointRaw(scratch[:0])
			return false, fmt.Errorf("%w: relation %q", ErrGlobalIndexFence, m.Relation)
		}
	} else {
		staged = append(staged, GlobalIndexStagedEntry{
			Key: GlobalIndexMarkerKey, Document: marker, Existed: false,
		})
	}
	host.SetPointRaw(scratch[:0])

	entryKeyString := byteview.String(m.EntryKey)
	host.TrackSerializablePointRead(entryKeyString)
	scratch, found, lookupErr := host.AppendRaw(host.PointRaw()[:0], entryKeyString)
	if lookupErr != nil {
		host.SetPointRaw(scratch[:0])
		return false, lookupErr
	}
	if found {
		equal := GlobalIndexLocatorsEqual(scratch, m.Value, m.LocatorCount)
		if m.Remove {
			if !equal {
				host.SetPointRaw(scratch[:0])
				return false, fmt.Errorf("%w: stale delete for relation %q", errs.TransactionConflict, m.Relation)
			}
			staged = append(staged, GlobalIndexStagedEntry{
				Key: entryKeyString, Remove: true, Existed: true,
			})
		} else if equal {
			host.SetPointRaw(scratch[:0])
			if len(staged) == 0 {
				return false, nil
			}
		} else if m.Unique {
			host.SetPointRaw(scratch[:0])
			return false, fmt.Errorf("%w: relation %q: %w", errs.TransactionConflict, m.Relation, ErrGlobalIndexUniqueConflict)
		} else {
			host.SetPointRaw(scratch[:0])
			return false, fmt.Errorf("%w: non-unique entry key collision in relation %q", errs.TransactionConflict, m.Relation)
		}
	} else if !m.Remove {
		staged = append(staged, GlobalIndexStagedEntry{
			Key: entryKeyString, Document: m.Value, Existed: false,
		})
	}
	host.SetPointRaw(scratch[:0])
	if len(staged) == 0 {
		return false, nil
	}
	if err := host.AdmitStaged(m.Relation, staged); err != nil {
		return false, err
	}
	if err := host.Checkpoint(ctx); err != nil {
		return false, err
	}
	if err := host.ApplyResolved(staged); err != nil {
		return false, err
	}
	return true, nil
}

// ValidateGlobalIndexLookupArgs validates arguments shared by single and batch
// global index lookups.
func ValidateGlobalIndexLookupArgs(
	relation string,
	indexID, incarnation uint64,
	keyTuples [][]byte,
	locatorCount uint8,
	maxRows int,
	maxBytes int64,
	visit func(locator []byte) error,
) error {
	if relation == "" || indexID == 0 || incarnation == 0 ||
		len(keyTuples) == 0 ||
		locatorCount == 0 || locatorCount > 8 ||
		maxRows < -1 || maxBytes < -1 || visit == nil {
		return ErrGlobalIndexRelation
	}
	for i := range keyTuples {
		if len(keyTuples[i]) == 0 || keyTuples[i][0] == 0 ||
			i != 0 && bytes.Compare(keyTuples[i-1], keyTuples[i]) >= 0 {
			return ErrGlobalIndexRelation
		}
	}
	return nil
}

// ValidateGlobalIndexRelation checks the replicated incarnation fence and key
// limits for a global index relation lookup.
func ValidateGlobalIndexRelation(
	relation string,
	indexID, incarnation uint64,
	keyTuples [][]byte,
	locatorCount uint8,
	unique bool,
	requireReplicated bool,
	replicatedRelation RelationDescriptor,
	replicated bool,
	maxKeyBytes int,
	checkLimits bool,
) error {
	if (requireReplicated && !replicated) || (replicated && replicatedRelation.Kind != RelationKindGlobalIndex) {
		return fmt.Errorf("%w: relation %q", ErrGlobalIndexRelation, relation)
	}
	if replicated && (replicatedRelation.IndexID != indexID ||
		replicatedRelation.Incarnation != incarnation ||
		replicatedRelation.LocatorCount != locatorCount ||
		replicatedRelation.Unique != unique) {
		return fmt.Errorf("%w: relation %q", ErrGlobalIndexFence, relation)
	}
	if checkLimits {
		for i := range keyTuples {
			if len(keyTuples[i]) > maxKeyBytes {
				return durable.ErrKeyTooLarge
			}
		}
	}
	return nil
}

// VerifyGlobalIndexMarker checks the standalone incarnation marker in snapshot.
func VerifyGlobalIndexMarker(
	snapshot *durable.Snapshot,
	pointRaw *[]byte,
	relation string,
	indexID, incarnation uint64,
) error {
	var markerStorage [43]byte
	marker := AppendGlobalIndexMarker(markerStorage[:0], indexID, incarnation)
	scratch, found, err := snapshot.AppendRaw((*pointRaw)[:0], []byte(GlobalIndexMarkerKey))
	if err != nil {
		*pointRaw = scratch[:0]
		return err
	}
	if !found || !bytes.Equal(scratch, marker) {
		*pointRaw = scratch[:0]
		return fmt.Errorf("%w: relation %q", ErrGlobalIndexFence, relation)
	}
	*pointRaw = scratch[:0]
	return nil
}

// LookupGlobalIndexSnapshotKeys scans unique or non-unique keyTuples from
// snapshot enforcing hard row and locator-byte caps.
func LookupGlobalIndexSnapshotKeys(
	ctx context.Context,
	checkpoint func(context.Context) error,
	snapshot *durable.Snapshot,
	pointRaw *[]byte,
	keyTuples [][]byte,
	locatorCount uint8,
	unique bool,
	maxRows int,
	maxBytes int64,
	visit func(locator []byte) error,
) error {
	rows := 0
	var resultBytes int64
	emit := func(locator []byte) error {
		if rows&63 == 0 {
			if checkpointErr := checkpoint(ctx); checkpointErr != nil {
				return checkpointErr
			}
		}
		if err := ValidateGlobalIndexLocator(locator, locatorCount); err != nil {
			return err
		}
		if maxRows != -1 && rows >= maxRows {
			return fmt.Errorf("%w: rows exceed %d", ErrGlobalIndexLookupTooLarge, maxRows)
		}
		locatorBytes := int64(len(locator))
		if maxBytes != -1 && locatorBytes > maxBytes-resultBytes {
			return fmt.Errorf("%w: locator bytes exceed %d", ErrGlobalIndexLookupTooLarge, maxBytes)
		}
		if err := visit(locator); err != nil {
			return err
		}
		rows++
		resultBytes += locatorBytes
		return nil
	}

	var scratch []byte
	var found bool
	var err error
	for i := range keyTuples {
		keyTuple := keyTuples[i]
		if unique {
			scratch, found, err = snapshot.AppendRaw((*pointRaw)[:0], keyTuple)
			if err == nil && found {
				err = emit(scratch)
			}
			*pointRaw = scratch[:0]
		} else {
			err = snapshot.RangePrefixRaw(keyTuple, func(_ []byte, locator []byte) error {
				return emit(locator)
			})
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// ValidateGlobalIndexLocator validates that value is a JSON array of exactly
// count string or number scalars.
func ValidateGlobalIndexLocator(value []byte, count uint8) error {
	if len(value) == 0 {
		return ErrGlobalIndexRelation
	}
	var entries [9]vibejson.IndexEntry
	index, err := vibejson.BuildIndex(value, entries[:])
	if err != nil {
		return fmt.Errorf("%w: locator JSON: %v", ErrGlobalIndexRelation, err)
	}
	root := index.Root()
	length, ok := root.ArrayLen()
	if !ok || length != int(count) {
		return fmt.Errorf("%w: locator has %d values, want %d", ErrGlobalIndexRelation, length, count)
	}
	for i := 0; i < length; i++ {
		node, _ := root.Index(i)
		if node.Kind() != jsondoc.String && node.Kind() != jsondoc.Number {
			return fmt.Errorf("%w: locator value %d is not string or number", ErrGlobalIndexRelation, i)
		}
	}
	return nil
}

// GlobalIndexLocatorsEqual compares two canonical global index locator JSON arrays.
func GlobalIndexLocatorsEqual(a, b []byte, count uint8) bool {
	var aEntries, bEntries [9]vibejson.IndexEntry
	aIndex, aErr := vibejson.BuildIndex(a, aEntries[:])
	bIndex, bErr := vibejson.BuildIndex(b, bEntries[:])
	if aErr != nil || bErr != nil {
		return false
	}
	aRoot, bRoot := aIndex.Root(), bIndex.Root()
	aLen, aOK := aRoot.ArrayLen()
	bLen, bOK := bRoot.ArrayLen()
	if !aOK || !bOK || aLen != int(count) || bLen != int(count) {
		return false
	}
	for i := 0; i < int(count); i++ {
		aNode, _ := aRoot.Index(i)
		bNode, _ := bRoot.Index(i)
		if aNode.Kind() != bNode.Kind() {
			return false
		}
		switch aNode.Kind() {
		case jsondoc.String:
			if !jsoncmp.RawStringEqual(
				aNode.Raw().Bytes(), aNode.Entry.Flags(),
				bNode.Raw().Bytes(), bNode.Entry.Flags(),
			) {
				return false
			}
		case jsondoc.Number:
			if !jsoncmp.NumberEqual(aNode.Raw().Bytes(), bNode.Raw().Bytes()) {
				return false
			}
		default:
			return false
		}
	}
	return true
}
