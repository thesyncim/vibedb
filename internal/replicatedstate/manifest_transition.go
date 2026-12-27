package replicatedstate

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store"
)

// ErrManifestTransition reports a malformed metadata-only manifest record or
// overlay row.
var ErrManifestTransition = errors.New("replicatedstate: invalid manifest transition")

// ManifestOp names the one relation-manifest change a metadata-only step
// makes. Each changes the manifest without transforming any stored row, so the
// step needs no data image, no capture, no exact cut and no route-gate drain.
type ManifestOp uint8

const (
	// ManifestAddLocalIndex declares a non-unique local index on a JSON
	// relation. Local index maintenance is derived by the store from row
	// images at apply time, so commands planned before and after the step
	// mean exactly the same thing.
	ManifestAddLocalIndex ManifestOp = iota + 1
	// ManifestDropLocalIndex retires a declared local index.
	ManifestDropLocalIndex
	// ManifestAddRelation appends an empty global-index relation to the
	// bundle. Its storage is created while applying the step
	// (RelationStorage.CreateRelation). Commands planned before the step
	// never name the new slot, so every admissible generation keeps its
	// meaning and the floor may stay.
	ManifestAddRelation
)

const (
	manifestTransitionFormat      uint16 = 1
	manifestTransitionHeaderBytes        = 240
	// manifestRelationBlockBytes is the fixed descriptor of an added
	// relation: global-index profile, validation digest and limits.
	manifestRelationBlockBytes = 32 + sha256.Size + 32
	// MaxManifestTransitionBytes bounds one encoded record: it always fits in
	// one replicated command.
	MaxManifestTransitionBytes = replication.MaxCommandBytes
)

var (
	manifestTransitionMagic          = [8]byte{'V', 'D', 'B', 'M', 'A', 'N', 0, 0}
	manifestTransitionChecksumDomain = []byte("vibedb/replicated-state/manifest-transition/format-0\x00")
	manifestTransitionDataDomain     = []byte("vibedb/replicated-state/manifest-data-chain/format-0\x00")
)

// ManifestTransition is one Raft-ordered metadata-only schema step. It moves
// the group from FromSchemaGeneration to FromSchemaGeneration+1 in place: the
// relation bundle, its durable handles and every stored row stay as they are.
// FromBinding is SplitCaptureBindingDigest of the exact binding the step was
// prepared against; To* digests are recomputed by every replica and must
// match, so a step that would diverge is refused deterministically.
type ManifestTransition struct {
	FromBinding          [sha256.Size]byte
	FromSchemaGeneration uint64
	FromManifest         [sha256.Size]byte
	ToManifest           [sha256.Size]byte
	FromApplyContract    [sha256.Size]byte
	ToApplyContract      [sha256.Size]byte
	// Floor is the lowest command schema generation admissible after the
	// step. It never falls and never exceeds FromSchemaGeneration: the step
	// controller raises it once the Drained proof shows that no execution pin
	// of a lower generation is live, so at most the generations the gateways
	// can still plan under stay admissible.
	Floor uint64
	// OperationDigest binds the catalog operation that authorized the step.
	OperationDigest [sha256.Size]byte
	Op              ManifestOp
	Relation        replication.RelationID
	// Index is the local index a local-index step adds or drops.
	Index store.IndexDefinition
	// Target describes the empty global-index relation added by ManifestAddRelation.
	Target ManifestRelation
}

func (op ManifestOp) relationStep() bool { return op == ManifestAddRelation }

// ToSchemaGeneration is the generation the step publishes.
func (t ManifestTransition) ToSchemaGeneration() uint64 { return t.FromSchemaGeneration + 1 }

// ManifestTransitionView is a validated borrowed record.
type ManifestTransitionView struct {
	ManifestTransition
	raw []byte
}

func (v ManifestTransitionView) Bytes() []byte { return v.raw[:len(v.raw):len(v.raw)] }

// IsManifestTransition reports whether data is framed as a manifest record.
func IsManifestTransition(data []byte) bool {
	return len(data) >= len(manifestTransitionMagic) &&
		bytes.Equal(data[:len(manifestTransitionMagic)], manifestTransitionMagic[:])
}

// AppendManifestTransition encodes t after dst.
func AppendManifestTransition(dst []byte, t ManifestTransition) ([]byte, error) {
	if err := validateManifestTransition(t); err != nil {
		return dst, err
	}
	name, kind := t.Index.Name, byte(t.Index.Kind)
	bodyBytes := manifestIndexBytes(t.Index)
	if t.Op.relationStep() {
		name, kind = t.Target.Name, byte(t.Target.Kind)
		bodyBytes = len(name) + manifestRelationBlockBytes
	}
	total := manifestTransitionHeaderBytes + bodyBytes + recordChecksumLen
	if total > MaxManifestTransitionBytes {
		return dst, fmt.Errorf("%w: record bound", ErrManifestTransition)
	}
	start := len(dst)
	dst = appendZeroBytes(dst, total)
	frame := dst[start:]
	copy(frame[:8], manifestTransitionMagic[:])
	binary.LittleEndian.PutUint16(frame[8:10], manifestTransitionFormat)
	binary.LittleEndian.PutUint16(frame[10:12], manifestTransitionHeaderBytes)
	binary.LittleEndian.PutUint32(frame[12:16], uint32(total))
	frame[16] = byte(t.Op)
	frame[17] = kind
	binary.LittleEndian.PutUint16(frame[18:20], uint16(t.Relation))
	copy(frame[24:56], t.FromBinding[:])
	binary.LittleEndian.PutUint64(frame[56:64], t.FromSchemaGeneration)
	copy(frame[64:96], t.FromManifest[:])
	copy(frame[96:128], t.ToManifest[:])
	copy(frame[128:160], t.FromApplyContract[:])
	copy(frame[160:192], t.ToApplyContract[:])
	copy(frame[192:224], t.OperationDigest[:])
	binary.LittleEndian.PutUint16(frame[224:226], uint16(len(name)))
	binary.LittleEndian.PutUint16(frame[226:228], uint16(len(t.Index.Paths)))
	binary.LittleEndian.PutUint64(frame[228:236], t.Floor)
	cursor := manifestTransitionHeaderBytes
	cursor += copy(frame[cursor:], name)
	if t.Op.relationStep() {
		putManifestRelationBlock(frame[cursor:cursor+manifestRelationBlockBytes], t.Target)
		cursor += manifestRelationBlockBytes
	} else {
		cursor = len(appendManifestPaths(frame[:cursor], t.Index.Paths))
	}
	if cursor != total-recordChecksumLen {
		panic("replicatedstate: manifest transition size diverged")
	}
	sealRecord(frame, manifestTransitionChecksumDomain)
	return dst, nil
}

// OpenManifestTransition validates data and returns a view borrowing it.
func OpenManifestTransition(data []byte) (ManifestTransitionView, error) {
	if len(data) < manifestTransitionHeaderBytes+recordChecksumLen ||
		len(data) > MaxManifestTransitionBytes || !IsManifestTransition(data) ||
		binary.LittleEndian.Uint16(data[8:10]) != manifestTransitionFormat ||
		binary.LittleEndian.Uint16(data[10:12]) != manifestTransitionHeaderBytes ||
		binary.LittleEndian.Uint32(data[12:16]) != uint32(len(data)) ||
		!allZero(data[20:24]) || !allZero(data[236:manifestTransitionHeaderBytes]) ||
		!verifyRecord(data, manifestTransitionChecksumDomain) {
		return ManifestTransitionView{}, fmt.Errorf("%w: envelope", ErrManifestTransition)
	}
	view := ManifestTransitionView{raw: data}
	t := &view.ManifestTransition
	t.Op = ManifestOp(data[16])
	if t.Op.relationStep() {
		t.Target.Kind = RelationKind(data[17])
	} else {
		t.Index.Kind = store.IndexKind(data[17])
	}
	t.Relation = replication.RelationID(binary.LittleEndian.Uint16(data[18:20]))
	copy(t.FromBinding[:], data[24:56])
	t.FromSchemaGeneration = binary.LittleEndian.Uint64(data[56:64])
	copy(t.FromManifest[:], data[64:96])
	copy(t.ToManifest[:], data[96:128])
	copy(t.FromApplyContract[:], data[128:160])
	copy(t.ToApplyContract[:], data[160:192])
	copy(t.OperationDigest[:], data[192:224])
	nameBytes := int(binary.LittleEndian.Uint16(data[224:226]))
	pathCount := int(binary.LittleEndian.Uint16(data[226:228]))
	t.Floor = binary.LittleEndian.Uint64(data[228:236])
	body := data[manifestTransitionHeaderBytes : len(data)-recordChecksumLen]
	if nameBytes > len(body) {
		return ManifestTransitionView{}, fmt.Errorf("%w: index name", ErrManifestTransition)
	}
	name := string(body[:nameBytes])
	body = body[nameBytes:]
	if t.Op.relationStep() {
		t.Target.Name = name
		if len(body) < manifestRelationBlockBytes {
			return ManifestTransitionView{}, fmt.Errorf("%w: relation descriptor", ErrManifestTransition)
		}
		readManifestRelationBlock(body[:manifestRelationBlockBytes], &t.Target)
		body = body[manifestRelationBlockBytes:]
	} else {
		t.Index.Name = name
	}
	var ok bool
	t.Index.Paths, body, ok = readManifestPaths(body, pathCount)
	if !ok {
		return ManifestTransitionView{}, fmt.Errorf("%w: index paths", ErrManifestTransition)
	}
	if len(body) != 0 {
		return ManifestTransitionView{}, fmt.Errorf("%w: trailing bytes", ErrManifestTransition)
	}
	if err := validateManifestTransition(*t); err != nil {
		return ManifestTransitionView{}, err
	}
	return view, nil
}

func validateManifestTransition(t ManifestTransition) error {
	if t.Op < ManifestAddLocalIndex || t.Op > ManifestAddRelation ||
		t.Relation == 0 || int(t.Relation) > replication.MaxRelationsPerBundle ||
		t.FromBinding == ([sha256.Size]byte{}) ||
		t.FromSchemaGeneration == 0 || t.FromSchemaGeneration == math.MaxUint64 ||
		t.Floor == 0 || t.Floor > t.FromSchemaGeneration ||
		t.FromManifest == ([sha256.Size]byte{}) || t.ToManifest == ([sha256.Size]byte{}) ||
		t.FromManifest == t.ToManifest ||
		t.FromApplyContract == ([sha256.Size]byte{}) || t.ToApplyContract == ([sha256.Size]byte{}) ||
		t.FromApplyContract == t.ToApplyContract ||
		t.OperationDigest == ([sha256.Size]byte{}) ||
		len(t.Index.Name) > math.MaxUint16 || len(t.Index.Paths) > math.MaxUint16 {
		return ErrManifestTransition
	}
	if t.Op.relationStep() {
		return validateManifestRelationStep(t)
	}
	if t.Target != (ManifestRelation{}) {
		return ErrManifestTransition
	}
	for _, path := range t.Index.Paths {
		if len(path) > math.MaxUint16 {
			return ErrManifestTransition
		}
	}
	// The record carries the canonical declaration, so every replica derives
	// the same manifest from it.
	canonical, err := canonicalLocalIndexes([]store.IndexDefinition{t.Index})
	if err != nil || len(canonical) != 1 || !sameManifestIndex(canonical[0], t.Index) {
		return errors.Join(ErrManifestTransition, err)
	}
	return nil
}

// validateManifestRelationStep checks a relation step's own fields. The
// added relation's slot is checked against the live bundle when the step
// applies.
func validateManifestRelationStep(t ManifestTransition) error {
	r := t.Target
	if len(t.Index.Name) != 0 || len(t.Index.Paths) != 0 || t.Index.Kind != 0 || t.Index.Unique ||
		r.Kind != RelationGlobalIndex || !validManifestRelationName(r.Name) {
		return ErrManifestTransition
	}
	if t.Relation == 1 {
		return ErrManifestTransition
	}
	if err := validateRelationSchema(r.relationTable(t.Relation)); err != nil {
		return errors.Join(ErrManifestTransition, err)
	}
	return nil
}

func validManifestRelationName(name string) bool {
	return name != "" && len(name) <= replication.MaxIdentityBytes && len(name) <= math.MaxUint16 &&
		utf8.ValidString(name) && strings.IndexByte(name, 0) < 0 && name != systemTableName
}

// relationTable is the bundle slot r describes, without storage.
func (r ManifestRelation) relationTable(id replication.RelationID) RelationTable {
	return RelationTable{
		Relation: id, Kind: r.Kind, Name: r.Name, GlobalIndex: r.GlobalIndex,
		Target: TableTarget{
			Validation: ValidationDeterministicMutation, ValidationDigest: r.ValidationDigest, Limits: r.Limits,
		},
	}
}

func sameManifestIndex(a, b store.IndexDefinition) bool {
	return a.Name == b.Name && a.Kind == b.Kind && slices.Equal(a.Paths, b.Paths)
}

// Both records store the name verbatim and each path with a uint16 length.
func manifestIndexBytes(index store.IndexDefinition) int {
	n := len(index.Name)
	for _, path := range index.Paths {
		n += 2 + len(path)
	}
	return n
}

func appendManifestPaths(dst []byte, paths []string) []byte {
	for _, path := range paths {
		if len(path) > math.MaxUint16 {
			return nil
		}
		dst = binary.LittleEndian.AppendUint16(dst, uint16(len(path)))
		dst = append(dst, path...)
	}
	return dst
}

func readManifestPaths(body []byte, count int) ([]string, []byte, bool) {
	if count == 0 {
		return nil, body, true
	}
	// Bound the allocation by the remaining length prefixes before decoding.
	if count > len(body)/2 {
		return nil, nil, false
	}
	paths := make([]string, count)
	for i := range paths {
		if len(body) < 2 {
			return nil, nil, false
		}
		n := int(binary.LittleEndian.Uint16(body))
		body = body[2:]
		if n > len(body) {
			return nil, nil, false
		}
		paths[i] = string(body[:n])
		body = body[n:]
	}
	return paths, body, true
}

func putManifestRelationBlock(dst []byte, r ManifestRelation) {
	putGlobalIndexProfile(dst[0:32], r.GlobalIndex)
	copy(dst[32:64], r.ValidationDigest[:])
	putTableLimits(dst[64:96], r.Limits)
}

func readManifestRelationBlock(src []byte, r *ManifestRelation) {
	r.GlobalIndex = readGlobalIndexProfile(src[0:32])
	copy(r.ValidationDigest[:], src[32:64])
	r.Limits = readTableLimits(src[64:96])
}

func putGlobalIndexProfile(dst []byte, p GlobalIndexProfile) {
	binary.LittleEndian.PutUint64(dst[0:8], p.IndexID)
	binary.LittleEndian.PutUint64(dst[8:16], p.Incarnation)
	dst[16] = p.LocatorCount
	if p.Unique {
		dst[17] = 1
	}
	dst[18] = byte(p.KeyEncoding)
	dst[19] = p.KeyArity
	binary.LittleEndian.PutUint32(dst[20:24], uint32(p.TupleVersion))
	binary.LittleEndian.PutUint32(dst[24:28], uint32(p.MapperVersion))
	dst[28] = p.BucketBits
}

func readGlobalIndexProfile(src []byte) GlobalIndexProfile {
	return GlobalIndexProfile{
		IndexID: binary.LittleEndian.Uint64(src[0:8]), Incarnation: binary.LittleEndian.Uint64(src[8:16]),
		LocatorCount: src[16], Unique: src[17] != 0, KeyEncoding: GlobalIndexKeyEncoding(src[18]),
		KeyArity:      src[19],
		TupleVersion:  distribution.TupleVersion(binary.LittleEndian.Uint32(src[20:24])),
		MapperVersion: distribution.MapperVersion(binary.LittleEndian.Uint32(src[24:28])),
		BucketBits:    src[28],
	}
}

func putTableLimits(dst []byte, l TableLimits) {
	binary.LittleEndian.PutUint64(dst[0:8], uint64(l.MaxKeyBytes))
	binary.LittleEndian.PutUint64(dst[8:16], uint64(l.MaxDocumentBytes))
	binary.LittleEndian.PutUint64(dst[16:24], uint64(l.MaxDistinctMutations))
	binary.LittleEndian.PutUint64(dst[24:32], uint64(l.MaxBatchBytes))
}

func readTableLimits(src []byte) TableLimits {
	limit := func(raw []byte) int {
		v := binary.LittleEndian.Uint64(raw)
		if v > math.MaxInt {
			return -1
		}
		return int(v)
	}
	return TableLimits{
		MaxKeyBytes: limit(src[0:8]), MaxDocumentBytes: limit(src[8:16]),
		MaxDistinctMutations: limit(src[16:24]), MaxBatchBytes: limit(src[24:32]),
	}
}

func manifestTransitionDataChain(previous [sha256.Size]byte, t ManifestTransitionView) [sha256.Size]byte {
	h := sha256.New()
	_, _ = h.Write(manifestTransitionDataDomain)
	_, _ = h.Write(previous[:])
	_, _ = h.Write(t.Bytes())
	var result [sha256.Size]byte
	_ = h.Sum(result[:0])
	return result
}
