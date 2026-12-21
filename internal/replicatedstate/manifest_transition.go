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
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/systemkey"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	pb "go.etcd.io/raft/v3/raftpb"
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
	// ManifestDropRelation removes a global-index relation. Later relations
	// move down one slot, so a command planned before the step could name a
	// different relation after it: the step raises the floor to its own
	// generation, and is therefore refused while any transaction is active.
	ManifestDropRelation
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

	manifestOverlayFormat      uint16 = 1
	manifestOverlayHeaderBytes        = 64
)

var (
	manifestTransitionMagic          = [8]byte{'V', 'D', 'B', 'M', 'A', 'N', 0, 0}
	manifestTransitionChecksumDomain = []byte("vibedb/replicated-state/manifest-transition/format-0\x00")
	manifestTransitionDataDomain     = []byte("vibedb/replicated-state/manifest-data-chain/format-0\x00")
	manifestOverlayChecksumDomain    = []byte("vibedb/replicated-state/manifest-overlay/format-0\x00")
	manifestOverlayKey               = [...]byte{systemkey.ManifestFirst}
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
	// Target is the relation a relation step adds (complete) or drops (Name
	// and Kind, binding the slot to the relation the proposer saw).
	Target ManifestRelation
}

func (op ManifestOp) relationStep() bool {
	return op == ManifestAddRelation || op == ManifestDropRelation
}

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
	total := manifestTransitionHeaderBytes + len(t.Index.Name) + recordChecksumLen
	for _, path := range t.Index.Paths {
		total += 2 + len(path)
	}
	if t.Op.relationStep() {
		total = manifestTransitionHeaderBytes + len(t.Target.Name) + recordChecksumLen
		if t.Op == ManifestAddRelation {
			total += manifestRelationBlockBytes
		}
	}
	if total > MaxManifestTransitionBytes {
		return dst, fmt.Errorf("%w: record bound", ErrManifestTransition)
	}
	start := len(dst)
	dst = append(dst, make([]byte, total)...)
	frame := dst[start:]
	copy(frame[:8], manifestTransitionMagic[:])
	binary.LittleEndian.PutUint16(frame[8:10], manifestTransitionFormat)
	binary.LittleEndian.PutUint16(frame[10:12], manifestTransitionHeaderBytes)
	binary.LittleEndian.PutUint32(frame[12:16], uint32(total))
	frame[16] = byte(t.Op)
	frame[17] = byte(t.Index.Kind)
	if t.Op.relationStep() {
		frame[17] = byte(t.Target.Kind)
	}
	binary.LittleEndian.PutUint16(frame[18:20], uint16(t.Relation))
	copy(frame[24:56], t.FromBinding[:])
	binary.LittleEndian.PutUint64(frame[56:64], t.FromSchemaGeneration)
	copy(frame[64:96], t.FromManifest[:])
	copy(frame[96:128], t.ToManifest[:])
	copy(frame[128:160], t.FromApplyContract[:])
	copy(frame[160:192], t.ToApplyContract[:])
	copy(frame[192:224], t.OperationDigest[:])
	binary.LittleEndian.PutUint16(frame[224:226], uint16(len(t.Index.Name)))
	binary.LittleEndian.PutUint16(frame[226:228], uint16(len(t.Index.Paths)))
	binary.LittleEndian.PutUint64(frame[228:236], t.Floor)
	cursor := manifestTransitionHeaderBytes
	if t.Op.relationStep() {
		binary.LittleEndian.PutUint16(frame[224:226], uint16(len(t.Target.Name)))
		cursor += copy(frame[cursor:], t.Target.Name)
		if t.Op == ManifestAddRelation {
			putManifestRelationBlock(frame[cursor:cursor+manifestRelationBlockBytes], t.Target)
			cursor += manifestRelationBlockBytes
		}
	}
	cursor += copy(frame[cursor:], t.Index.Name)
	for _, path := range t.Index.Paths {
		binary.LittleEndian.PutUint16(frame[cursor:cursor+2], uint16(len(path)))
		cursor += 2
		cursor += copy(frame[cursor:], path)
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
		!zeroBytes(data[20:24]) || !zeroBytes(data[236:manifestTransitionHeaderBytes]) ||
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
	if t.Op.relationStep() {
		t.Target.Name = string(body[:nameBytes])
		body = body[nameBytes:]
		if t.Op == ManifestAddRelation {
			if len(body) < manifestRelationBlockBytes {
				return ManifestTransitionView{}, fmt.Errorf("%w: relation descriptor", ErrManifestTransition)
			}
			readManifestRelationBlock(body[:manifestRelationBlockBytes], &t.Target)
			body = body[manifestRelationBlockBytes:]
		}
		nameBytes = 0
	}
	t.Index.Name = string(body[:nameBytes])
	body = body[nameBytes:]
	if pathCount > 0 {
		t.Index.Paths = make([]string, 0, pathCount)
	}
	for range pathCount {
		if len(body) < 2 {
			return ManifestTransitionView{}, fmt.Errorf("%w: index paths", ErrManifestTransition)
		}
		n := int(binary.LittleEndian.Uint16(body[:2]))
		if n > len(body)-2 {
			return ManifestTransitionView{}, fmt.Errorf("%w: index paths", ErrManifestTransition)
		}
		t.Index.Paths = append(t.Index.Paths, string(body[2:2+n]))
		body = body[2+n:]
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
	if t.Op < ManifestAddLocalIndex || t.Op > ManifestDropRelation ||
		t.Relation == 0 || int(t.Relation) > replication.MaxRelationsPerBundle ||
		t.FromBinding == ([sha256.Size]byte{}) ||
		t.FromSchemaGeneration == 0 || t.FromSchemaGeneration == math.MaxUint64 ||
		t.Floor == 0 || t.Floor > t.FromSchemaGeneration && t.Op != ManifestDropRelation ||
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
	if err != nil || len(canonical) != 1 || canonical[0].Name != t.Index.Name ||
		canonical[0].Kind != t.Index.Kind || !slices.Equal(canonical[0].Paths, t.Index.Paths) {
		return errors.Join(ErrManifestTransition, err)
	}
	return nil
}

// validateManifestRelationStep checks a relation step's own fields. The
// dropped relation's slot and the added relation's slot are checked against
// the live bundle when the step applies.
func validateManifestRelationStep(t ManifestTransition) error {
	r := t.Target
	if len(t.Index.Name) != 0 || len(t.Index.Paths) != 0 || t.Index.Kind != 0 || t.Index.Unique ||
		r.Kind != RelationGlobalIndex || !validManifestRelationName(r.Name) {
		return ErrManifestTransition
	}
	if t.Op == ManifestDropRelation {
		// Slots move down, so no generation before the step stays
		// admissible after it.
		if t.Floor != t.ToSchemaGeneration() || r.GlobalIndex != (GlobalIndexProfile{}) ||
			r.ValidationDigest != ([sha256.Size]byte{}) || r.Limits != (TableLimits{}) {
			return ErrManifestTransition
		}
		return nil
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

// manifestCandidate is the relation bundle a step publishes.
type manifestCandidate struct {
	relations []relationTable
	manifest  [sha256.Size]byte
	contract  [sha256.Size]byte
	floor     uint64
}

// manifestTransitionOutcome classifies t against the live machine. A step
// prepared against coordinates or a manifest that have since moved, or whose
// declared result this replica does not derive, is refused: the refusal is a
// deterministic function of replicated state, so every replica refuses it.
// A step that keeps the floor has no active-transaction precondition: every
// generation since the floor stays admissible, so a transaction sealed under
// an earlier one still settles. A step that raises the floor would strand the
// waves of such a transaction, so it is refused while any control is active;
// the controller retries the raise, and steps that keep the floor proceed.
func (m *Machine) manifestTransitionOutcome(t ManifestTransitionView) (manifestCandidate, TransitionRefusalReason, error) {
	if t.FromBinding != SplitCaptureBindingDigest(m.binding) ||
		t.FromSchemaGeneration != m.binding.SchemaGeneration {
		return manifestCandidate{}, TransitionRefusedCoordinates,
			fmt.Errorf("%w: source coordinates", ErrManifestTransition)
	}
	// An active split capture binds the source's exact schema generation and
	// manifest; a step under it would retire the capture on reopen.
	if m.splitCaptureActivation != nil {
		return manifestCandidate{}, TransitionRefusedActiveSplit,
			fmt.Errorf("%w: split capture active", ErrManifestTransition)
	}
	if t.FromManifest != m.manifestDigest || t.FromApplyContract != m.applyContract {
		return manifestCandidate{}, TransitionRefusedManifest,
			fmt.Errorf("%w: source manifest or apply contract", ErrManifestTransition)
	}
	candidate, err := m.deriveManifestCandidate(t.ManifestTransition)
	if err != nil {
		return manifestCandidate{}, TransitionRefusedManifest, err
	}
	if m.manifestFloorRises(t.Floor) && m.state.ActiveTransactionCount != 0 {
		return manifestCandidate{}, TransitionRefusedActiveTransactions,
			fmt.Errorf("%w: floor raise under %d active transaction(s)", ErrManifestTransition, m.state.ActiveTransactionCount)
	}
	if candidate.manifest != t.ToManifest || candidate.contract != t.ToApplyContract {
		return manifestCandidate{}, TransitionRefusedManifest,
			fmt.Errorf("%w: target manifest or apply contract", ErrManifestTransition)
	}
	return candidate, TransitionRefusedNone, nil
}

// deriveManifestCandidate computes the bundle t would publish from the live
// bundle. Relation handles, validators and placement accumulators are shared:
// only the local index declarations and the digests change.
func (m *Machine) deriveManifestCandidate(t ManifestTransition) (manifestCandidate, error) {
	var relations []relationTable
	var err error
	if t.Op.relationStep() {
		relations, err = m.deriveManifestRelations(t)
	} else {
		relations, err = m.deriveManifestLocalIndexes(t)
	}
	if err != nil {
		return manifestCandidate{}, err
	}
	candidate, err := m.sealManifestCandidate(t.ToSchemaGeneration(), relations)
	if err != nil {
		return manifestCandidate{}, err
	}
	// The floor never re-admits a generation that is already stale.
	if t.Floor < m.lowestAdmissibleSchemaGeneration() {
		return manifestCandidate{}, fmt.Errorf("%w: floor falls", ErrManifestTransition)
	}
	candidate.floor = t.Floor
	return candidate, nil
}

func (m *Machine) deriveManifestLocalIndexes(t ManifestTransition) ([]relationTable, error) {
	ordinal := int(t.Relation) - 1
	if ordinal < 0 || ordinal >= len(m.relations) || m.relations[ordinal].kind != RelationJSON {
		return nil, fmt.Errorf("%w: relation %d", ErrManifestTransition, t.Relation)
	}
	current := m.relations[ordinal].localIndexes
	at := slices.IndexFunc(current, func(index store.IndexDefinition) bool { return index.Name == t.Index.Name })
	var indexes []store.IndexDefinition
	switch t.Op {
	case ManifestAddLocalIndex:
		if at >= 0 {
			return nil, fmt.Errorf("%w: index %q exists", ErrManifestTransition, t.Index.Name)
		}
		var err error
		indexes, err = canonicalLocalIndexes(append(slices.Clone(current), t.Index))
		if err != nil {
			return nil, errors.Join(ErrManifestTransition, err)
		}
	case ManifestDropLocalIndex:
		if at < 0 || current[at].Kind != t.Index.Kind || !slices.Equal(current[at].Paths, t.Index.Paths) {
			return nil, fmt.Errorf("%w: index %q is not declared", ErrManifestTransition, t.Index.Name)
		}
		indexes = slices.Delete(slices.Clone(current), at, at+1)
		if len(indexes) == 0 {
			indexes = nil
		}
	default:
		return nil, ErrManifestTransition
	}
	relations := slices.Clone(m.relations)
	relations[ordinal].localIndexes = indexes
	return relations, nil
}

// deriveManifestRelations is the bundle a relation step publishes. An added
// relation takes the next slot and has no storage until the step applies; a
// dropped relation's later slots move down one.
func (m *Machine) deriveManifestRelations(t ManifestTransition) ([]relationTable, error) {
	switch t.Op {
	case ManifestAddRelation:
		if int(t.Relation) != len(m.relations)+1 {
			return nil, fmt.Errorf("%w: added relation slot %d", ErrManifestTransition, t.Relation)
		}
		for i := range m.relations {
			if m.relations[i].name == t.Target.Name {
				return nil, fmt.Errorf("%w: relation %q exists", ErrManifestTransition, t.Target.Name)
			}
		}
		spec := t.Target.relationTable(t.Relation)
		relations := slices.Clone(m.relations)
		return append(relations, relationTable{
			id: spec.Relation, kind: spec.Kind, name: strings.Clone(spec.Name),
			target: spec.Target, globalIndex: spec.GlobalIndex,
		}), nil
	case ManifestDropRelation:
		ordinal := int(t.Relation) - 1
		if ordinal <= 0 || ordinal >= len(m.relations) ||
			m.relations[ordinal].kind != t.Target.Kind || m.relations[ordinal].name != t.Target.Name {
			return nil, fmt.Errorf("%w: relation %d is not %q", ErrManifestTransition, t.Relation, t.Target.Name)
		}
		relations := slices.Delete(slices.Clone(m.relations), ordinal, ordinal+1)
		for i := ordinal; i < len(relations); i++ {
			relations[i].id = replication.RelationID(i + 1)
		}
		return relations, nil
	default:
		return nil, ErrManifestTransition
	}
}

func (m *Machine) sealManifestCandidate(generation uint64, relations []relationTable) (manifestCandidate, error) {
	manifest := relationManifestDigest(generation, relations)
	for i := range relations {
		relations[i].contract = relationContractDigest(manifest, &relations[i])
	}
	contract, err := bundleApplyContractDigest(
		manifest, relations, m.options.MaxSessions, m.options.RetryWindow,
		m.options.RequestLedgerCapacityBytes, m.options.RequestLedgerCleanupReserveBytes,
		m.options.RequestLedgerRange, routeGateRecordLimit(),
	)
	if err != nil {
		return manifestCandidate{}, err
	}
	return manifestCandidate{relations: relations, manifest: manifest, contract: contract}, nil
}

// PrepareManifestTransition fills the From and To digests of t against the
// live machine, the proposer's view of the result every replica recomputes,
// and a zero Floor with the current floor.
func (m *Machine) PrepareManifestTransition(t ManifestTransition) (ManifestTransition, error) {
	if m == nil {
		return ManifestTransition{}, ErrInvalidTable
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if err := m.checkUsable(); err != nil {
		return ManifestTransition{}, err
	}
	t.FromBinding = SplitCaptureBindingDigest(m.binding)
	t.FromSchemaGeneration = m.binding.SchemaGeneration
	t.FromManifest = m.manifestDigest
	t.FromApplyContract = m.applyContract
	if t.Floor == 0 {
		t.Floor = m.lowestAdmissibleSchemaGeneration()
		if t.Op == ManifestDropRelation {
			t.Floor = t.ToSchemaGeneration()
		}
	}
	candidate, err := m.deriveManifestCandidate(t)
	if err != nil {
		return ManifestTransition{}, err
	}
	t.ToManifest = candidate.manifest
	t.ToApplyContract = candidate.contract
	return t, validateManifestTransition(t)
}

// AdmissibleSchemaGenerations returns the inclusive range of command schema
// generations the machine admits. Outside a run of metadata-only steps both
// bounds are the binding's generation.
func (m *Machine) AdmissibleSchemaGenerations() (floor, current uint64) {
	if m == nil {
		return 0, 0
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	current = m.binding.SchemaGeneration
	if m.manifestFloorSet {
		return m.manifestFloor, current
	}
	return current, current
}

// LocalIndexes returns the declared local indexes of relation, in canonical
// order. A declared index may not yet be physically present in the store.
func (m *Machine) LocalIndexes(relation replication.RelationID) ([]store.IndexDefinition, error) {
	if m == nil {
		return nil, ErrInvalidTable
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	ordinal := int(relation) - 1
	if ordinal < 0 || ordinal >= len(m.relations) {
		return nil, ErrInvalidTable
	}
	out := make([]store.IndexDefinition, len(m.relations[ordinal].localIndexes))
	for i, index := range m.relations[ordinal].localIndexes {
		out[i] = store.IndexDefinition{Name: index.Name, Kind: index.Kind, Paths: slices.Clone(index.Paths)}
	}
	return out, nil
}

// schemaGenerationAdmissible is the command schema fence. A metadata-only
// step never changes what a command means, so every generation from the floor
// of the current run of such steps up to the binding's is admitted.
func (m *Machine) schemaGenerationAdmissible(generation uint64) bool {
	current := m.binding.SchemaGeneration
	return generation == current ||
		(m.manifestFloorSet && generation >= m.manifestFloor && generation < current)
}

// manifestOverlay is the durable, self-describing relation manifest a
// metadata-only step published. It is one hidden system row, rewritten only
// by manifest steps, so reopen and snapshot restore derive the live bundle
// (its relations, their slots and their local indexes) without consulting
// any external catalog.
type manifestOverlay struct {
	base       uint64
	floor      uint64
	generation uint64
	manifest   [sha256.Size]byte
	relations  []overlayRelation
}

type overlayRelation struct {
	ManifestRelation
	indexes []store.IndexDefinition
}

func appendManifestOverlay(dst []byte, overlay manifestOverlay) ([]byte, error) {
	if overlay.base == 0 || overlay.base >= overlay.generation ||
		overlay.floor == 0 || overlay.generation < overlay.floor ||
		len(overlay.relations) == 0 || len(overlay.relations) > replication.MaxRelationsPerBundle {
		return dst, ErrManifestTransition
	}
	start := len(dst)
	dst = append(dst, make([]byte, manifestOverlayHeaderBytes)...)
	frame := dst[start:]
	binary.LittleEndian.PutUint16(frame[0:2], manifestOverlayFormat)
	binary.LittleEndian.PutUint16(frame[2:4], uint16(len(overlay.relations)))
	binary.LittleEndian.PutUint64(frame[8:16], overlay.floor)
	binary.LittleEndian.PutUint64(frame[16:24], overlay.generation)
	copy(frame[24:56], overlay.manifest[:])
	binary.LittleEndian.PutUint64(frame[56:64], overlay.base)
	for i := range overlay.relations {
		relation := &overlay.relations[i]
		if !validManifestRelationName(relation.Name) || len(relation.indexes) > math.MaxUint16 {
			return dst[:start], ErrManifestTransition
		}
		dst = append(dst, byte(relation.Kind))
		dst = binary.LittleEndian.AppendUint16(dst, uint16(len(relation.Name)))
		dst = append(dst, relation.Name...)
		at := len(dst)
		dst = append(dst, make([]byte, manifestRelationBlockBytes)...)
		putManifestRelationBlock(dst[at:], relation.ManifestRelation)
		dst = binary.LittleEndian.AppendUint16(dst, uint16(len(relation.indexes)))
		for _, index := range relation.indexes {
			if len(index.Name) > math.MaxUint16 || len(index.Paths) > math.MaxUint16 {
				return dst[:start], ErrManifestTransition
			}
			dst = append(dst, byte(index.Kind))
			dst = binary.LittleEndian.AppendUint16(dst, uint16(len(index.Name)))
			dst = append(dst, index.Name...)
			dst = binary.LittleEndian.AppendUint16(dst, uint16(len(index.Paths)))
			for _, path := range index.Paths {
				if len(path) > math.MaxUint16 {
					return dst[:start], ErrManifestTransition
				}
				dst = binary.LittleEndian.AppendUint16(dst, uint16(len(path)))
				dst = append(dst, path...)
			}
		}
	}
	dst = append(dst, make([]byte, recordChecksumLen)...)
	sealRecord(dst[start:], manifestOverlayChecksumDomain)
	return dst, nil
}

func openManifestOverlay(data []byte) (manifestOverlay, error) {
	if len(data) < manifestOverlayHeaderBytes+recordChecksumLen ||
		binary.LittleEndian.Uint16(data[0:2]) != manifestOverlayFormat ||
		!zeroBytes(data[4:8]) || !verifyRecord(data, manifestOverlayChecksumDomain) {
		return manifestOverlay{}, fmt.Errorf("%w: overlay envelope", ErrManifestTransition)
	}
	overlay := manifestOverlay{
		floor:      binary.LittleEndian.Uint64(data[8:16]),
		generation: binary.LittleEndian.Uint64(data[16:24]),
	}
	copy(overlay.manifest[:], data[24:56])
	overlay.base = binary.LittleEndian.Uint64(data[56:64])
	count := int(binary.LittleEndian.Uint16(data[2:4]))
	if overlay.base == 0 || overlay.base >= overlay.generation ||
		overlay.floor == 0 || overlay.generation < overlay.floor ||
		count == 0 || count > replication.MaxRelationsPerBundle {
		return manifestOverlay{}, fmt.Errorf("%w: overlay header", ErrManifestTransition)
	}
	body := data[manifestOverlayHeaderBytes : len(data)-recordChecksumLen]
	take := func(n int) ([]byte, bool) {
		if n > len(body) {
			return nil, false
		}
		out := body[:n]
		body = body[n:]
		return out, true
	}
	u16 := func() (int, bool) {
		raw, ok := take(2)
		if !ok {
			return 0, false
		}
		return int(binary.LittleEndian.Uint16(raw)), true
	}
	malformed := fmt.Errorf("%w: overlay relation", ErrManifestTransition)
	overlay.relations = make([]overlayRelation, count)
	for ordinal := range overlay.relations {
		relation := &overlay.relations[ordinal]
		kind, ok := take(1)
		nameBytes, nameOK := u16()
		if !ok || !nameOK {
			return manifestOverlay{}, malformed
		}
		name, ok := take(nameBytes)
		block, blockOK := take(manifestRelationBlockBytes)
		n, countOK := u16()
		if !ok || !blockOK || !countOK {
			return manifestOverlay{}, malformed
		}
		relation.Kind, relation.Name = RelationKind(kind[0]), string(name)
		readManifestRelationBlock(block, &relation.ManifestRelation)
		var declared []store.IndexDefinition
		for range n {
			kind, ok := take(1)
			nameBytes, nameOK := u16()
			if !ok || !nameOK {
				return manifestOverlay{}, fmt.Errorf("%w: overlay index", ErrManifestTransition)
			}
			name, ok := take(nameBytes)
			paths, pathsOK := u16()
			if !ok || !pathsOK {
				return manifestOverlay{}, fmt.Errorf("%w: overlay index", ErrManifestTransition)
			}
			index := store.IndexDefinition{Name: string(name), Kind: store.IndexKind(kind[0])}
			for range paths {
				pathBytes, ok := u16()
				path, pathOK := take(pathBytes)
				if !ok || !pathOK {
					return manifestOverlay{}, fmt.Errorf("%w: overlay path", ErrManifestTransition)
				}
				index.Paths = append(index.Paths, string(path))
			}
			declared = append(declared, index)
		}
		canonical, err := canonicalLocalIndexes(declared)
		if err != nil || len(canonical) != len(declared) {
			return manifestOverlay{}, errors.Join(ErrManifestTransition, err)
		}
		for i := range canonical {
			if canonical[i].Name != declared[i].Name || canonical[i].Kind != declared[i].Kind ||
				!slices.Equal(canonical[i].Paths, declared[i].Paths) {
				return manifestOverlay{}, fmt.Errorf("%w: overlay is not canonical", ErrManifestTransition)
			}
		}
		relation.indexes = canonical
		spec := relation.relationTable(replication.RelationID(ordinal + 1))
		spec.LocalIndexes = canonical
		if !validManifestRelationName(relation.Name) || validateRelationSchema(spec) != nil {
			return manifestOverlay{}, malformed
		}
		for prior := range ordinal {
			if overlay.relations[prior].Name == relation.Name {
				return manifestOverlay{}, malformed
			}
		}
	}
	if len(body) != 0 {
		return manifestOverlay{}, fmt.Errorf("%w: overlay trailing bytes", ErrManifestTransition)
	}
	return overlay, nil
}

func manifestOverlayFor(candidate manifestCandidate, base, generation uint64) manifestOverlay {
	overlay := manifestOverlay{
		base: base, floor: candidate.floor, generation: generation, manifest: candidate.manifest,
		relations: make([]overlayRelation, len(candidate.relations)),
	}
	for i := range candidate.relations {
		relation := &candidate.relations[i]
		overlay.relations[i] = overlayRelation{
			ManifestRelation: ManifestRelation{
				Name: relation.name, Kind: relation.kind, GlobalIndex: relation.globalIndex,
				ValidationDigest: relation.target.ValidationDigest, Limits: relation.target.Limits,
			},
			indexes: relation.localIndexes,
		}
	}
	return overlay
}

// validateDeclaredIndexCatalog is the index-catalog rule for a relation whose
// manifest a metadata-only step published. The store builds and retires
// physical local indexes after the step, so it may lag the declaration in
// either direction: a declared index may be absent or still building, and a
// retired one may still be present. Logical row images, and therefore every
// apply outcome, are independent of either. An index present under a declared
// name must be that declaration.
func validateDeclaredIndexCatalog(got []store.IndexInfo, want []store.IndexDefinition) error {
	for i := range got {
		at := slices.IndexFunc(want, func(index store.IndexDefinition) bool { return index.Name == got[i].Name })
		if at < 0 {
			continue
		}
		declared := &want[at]
		if got[i].Kind != declared.Kind || got[i].Unique ||
			int(got[i].ColumnCount) != len(declared.Paths) {
			return ErrSchemaProfile
		}
		for column := range declared.Paths {
			if got[i].Columns[column] != declared.Paths[column] {
				return ErrSchemaProfile
			}
		}
	}
	return nil
}

// manifestTransitionState is the state and overlay row a step publishes.
func (m *Machine) manifestTransitionState(
	meta raftmodel.ApplyMeta,
	digest [sha256.Size]byte,
	transition ManifestTransitionView,
	candidate manifestCandidate,
) (State, []transactionRowMutation, error) {
	row, err := appendManifestOverlay(nil, manifestOverlayFor(candidate, m.manifestRunBase(), transition.ToSchemaGeneration()))
	if err != nil {
		return State{}, nil, err
	}
	next := m.nextState(meta, RecordManifest, digest)
	next.Binding.SchemaGeneration = transition.ToSchemaGeneration()
	next.ApplyContractDigest = candidate.contract
	next.DataChainDigest = manifestTransitionDataChain(m.state.DataChainDigest, transition)
	return next, []transactionRowMutation{{key: manifestOverlayKey[:], value: row}}, nil
}

func (m *Machine) admitManifestTransition(data []byte) error {
	transition, err := OpenManifestTransition(data)
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	defer m.releaseMutationPlan()
	if err := m.checkUsable(); err != nil {
		return err
	}
	if !m.initialized || m.state.Applied == math.MaxUint64-1 {
		return ErrAdmissionBound
	}
	candidate, _, err := m.manifestTransitionOutcome(transition)
	if err != nil {
		return err
	}
	meta := raftmodel.ApplyMeta{Index: m.state.Applied + 1, Term: 1, Type: pb.EntryNormal}
	next, rows, err := m.manifestTransitionState(meta, m.entryHasher.sum(meta, transition.Bytes()), transition, candidate)
	if err != nil {
		return err
	}
	return m.checkTransitionCapacity(next, nil, commandPlan{systemRows: rows})
}

// applyManifestTransitionLocked applies one metadata-only step in place. The
// state row, the overlay row and the new generation commit in one group
// transaction; the in-memory bundle switches only after it is durable.
func (m *Machine) applyManifestTransitionLocked(
	meta raftmodel.ApplyMeta,
	digest [sha256.Size]byte,
	data []byte,
) (raftmodel.Publication, error) {
	transition, err := OpenManifestTransition(data)
	if err != nil {
		return raftmodel.Publication{}, m.fail(err)
	}
	candidate, reason, outcomeErr := m.manifestTransitionOutcome(transition)
	if reason != TransitionRefusedNone {
		return m.refuseTransitionLocked(meta, digest, data, reason)
	}
	if outcomeErr != nil {
		return raftmodel.Publication{}, m.fail(outcomeErr)
	}
	base := m.manifestRunBase()
	next, rows, err := m.manifestTransitionState(meta, digest, transition, candidate)
	if err != nil {
		return raftmodel.Publication{}, m.fail(err)
	}
	// A relation step changes the group's members while applying this index,
	// before its update, so the group records the change at exactly it.
	// Failing here is replica-local (I/O, space), never a refusal.
	if transition.Op.relationStep() {
		if err := m.applyManifestRelationStorage(meta.Index, transition.ManifestTransition, &candidate); err != nil {
			return raftmodel.Publication{}, m.fail(err)
		}
	}
	members, limits, err := m.manifestBundleMembers(candidate.relations)
	if err != nil {
		return raftmodel.Publication{}, m.fail(err)
	}
	// persistTransitionRows derives the placement digest from the live
	// bundle, so the candidate is installed first and restored on failure.
	priorRelations, priorManifest, priorContract := m.relations, m.manifestDigest, m.applyContract
	priorMembers, priorLimits := m.members, m.options.TxnLimits
	m.relations, m.manifestDigest, m.applyContract = candidate.relations, candidate.manifest, candidate.contract
	m.members, m.options.TxnLimits = members, limits
	if err := m.persistTransitionRows(next, nil, commandPlan{}, rows); err != nil {
		m.relations, m.manifestDigest, m.applyContract = priorRelations, priorManifest, priorContract
		m.members, m.options.TxnLimits = priorMembers, priorLimits
		return raftmodel.Publication{}, m.fail(err)
	}
	if transition.Op.relationStep() {
		// The opened image no longer describes the bundle.
		m.openedImageDigest, m.openedImageApplied = [sha256.Size]byte{}, 0
	}
	m.manifestBase = base
	m.manifestFloor, m.manifestFloorSet = candidate.floor, true
	return clonePublication(m.publication), nil
}

// applyManifestRelationStorage creates the storage of an added relation, or
// removes a dropped one, and binds the candidate to it.
func (m *Machine) applyManifestRelationStorage(applied uint64, t ManifestTransition, candidate *manifestCandidate) error {
	storage := m.options.RelationStorage
	if storage == nil {
		return fmt.Errorf("%w: no relation storage for a relation step", ErrInvalidOptions)
	}
	if t.Op == ManifestDropRelation {
		return storage.DropRelation(applied, t.Target.Name)
	}
	target, err := storage.CreateRelation(applied, t.Target)
	if err != nil {
		return err
	}
	added := &candidate.relations[len(candidate.relations)-1]
	spec := t.Target.relationTable(added.id)
	spec.Target.Table, spec.Target.Validator = target.Table, target.Validator
	spec.Target.ObserveMutationAttempt = target.ObserveMutationAttempt
	if target.Validation != spec.Target.Validation || target.ValidationDigest != spec.Target.ValidationDigest ||
		target.Limits != spec.Target.Limits {
		return fmt.Errorf("%w: created relation %q differs from its declaration", ErrSchemaProfile, t.Target.Name)
	}
	if err := validateRelationTarget(spec); err != nil {
		return fmt.Errorf("created relation %q: %w", t.Target.Name, err)
	}
	if target.Table.Len() != 0 {
		return fmt.Errorf("%w: created relation %q is not empty", ErrStateCorrupt, t.Target.Name)
	}
	added.target = spec.Target
	placementValidator, enabled := target.Validator.(GlobalIndexPlacementValidator)
	placementRange := m.binding.OwnedRange
	if enabled {
		placementRange = placementValidator.GlobalIndexPlacementRange()
		if !placementRange.Valid() {
			return ErrSchemaProfile
		}
	}
	added.placement = newRelationPlacementAccumulator(placementRange, enabled)
	return nil
}

// manifestBundleMembers is the group membership and transaction profile of
// a candidate bundle: the system table, every relation, then the reserved
// capture target.
func (m *Machine) manifestBundleMembers(relations []relationTable) ([]durable.NamedTable, durable.TxnLimits, error) {
	members := make([]durable.NamedTable, 0, len(relations)+2)
	members = append(members, durable.NamedTable{Name: systemTableName, Table: m.system.Table})
	for i := range relations {
		members = append(members, durable.NamedTable{Name: relations[i].name, Table: relations[i].target.Table})
	}
	if target := m.reservedCaptureTarget; target.Table != nil || target.Name != "" {
		members = append(members, durable.NamedTable{Name: target.Name, Table: target.Table})
	}
	// The group, not this list, is the authority on membership: a dropped
	// member stays in it until a checkpoint's cut passes its departure.
	if err := m.txnLog.ValidateTables(members); err != nil {
		return nil, durable.TxnLimits{}, fmt.Errorf("%w: transaction-log bundle binding: %w", ErrInvalidTable, err)
	}
	limits, err := grownBundleTxnLimits(m.system, relations, m.options)
	return members, limits, err
}

// adoptManifestOverlay makes reopen self-describing after a metadata-only
// step. When the hidden overlay row describes the persisted state's schema
// generation, it replaces the caller's local index declarations, the caller's
// binding may name any admissible generation of the run, and the published
// manifest is recomputed and authenticated against the row. An overlay older
// than the state was superseded by a later full schema image (which rebuilds
// the bundle from the complete catalog) and is ignored.
func (m *Machine) adoptManifestOverlay(system *durable.Snapshot, binding *Binding) (bool, error) {
	if system == nil {
		return false, ErrInconsistentSnapshot
	}
	raw, found, err := system.AppendRaw(nil, manifestOverlayKey[:])
	if err != nil || !found {
		return false, err
	}
	stateRaw, statePresent, err := system.AppendRaw(nil, stateKey)
	if err != nil {
		return false, err
	}
	if !statePresent {
		return false, fmt.Errorf("%w: manifest overlay without state", ErrStateCorrupt)
	}
	state, err := OpenState(stateRaw)
	if err != nil {
		return false, err
	}
	overlay, err := openManifestOverlay(raw)
	if err != nil {
		return false, errors.Join(err, ErrStateCorrupt)
	}
	generation := state.Binding.SchemaGeneration
	switch {
	case overlay.generation < generation:
		return false, nil
	case overlay.generation > generation || len(overlay.relations) != len(m.relations) ||
		binding.SchemaGeneration < overlay.base || binding.SchemaGeneration > generation:
		return false, fmt.Errorf("%w: manifest overlay generation", ErrStateCorrupt)
	}
	relations, err := overlayBundle(m.relations, overlay)
	if err != nil {
		return false, err
	}
	if relations[0].name != m.userName {
		return false, fmt.Errorf("%w: manifest overlay user relation", ErrStateCorrupt)
	}
	candidate, err := m.sealManifestCandidate(generation, relations)
	if err != nil {
		return false, err
	}
	if candidate.manifest != overlay.manifest {
		return false, fmt.Errorf("%w: manifest overlay digest", ErrStateCorrupt)
	}
	m.relations, m.manifestDigest, m.applyContract = candidate.relations, candidate.manifest, candidate.contract
	m.manifestFloor, m.manifestFloorSet, m.manifestBase = overlay.floor, true, overlay.base
	binding.SchemaGeneration = generation
	return true, nil
}

// overlayBundle binds the overlay's relations, in the overlay's slots, to the
// caller's opened relations. The caller names its relations in any slot
// order, but must open exactly the overlay's set: the relations a recovery at
// this cut has (a WAL-backed group's root vector names exactly their
// members), each with the descriptor the overlay records.
func overlayBundle(opened []relationTable, overlay manifestOverlay) ([]relationTable, error) {
	relations := make([]relationTable, len(overlay.relations))
	for i := range overlay.relations {
		want := &overlay.relations[i]
		at := slices.IndexFunc(opened, func(r relationTable) bool { return r.name == want.Name })
		if at < 0 {
			return nil, fmt.Errorf("%w: manifest overlay relation %q is not open", ErrStateCorrupt, want.Name)
		}
		got := opened[at]
		if got.kind != want.Kind || got.globalIndex != want.GlobalIndex ||
			got.target.Validation != ValidationDeterministicMutation ||
			got.target.ValidationDigest != want.ValidationDigest || got.target.Limits != want.Limits {
			return nil, fmt.Errorf("%w: manifest overlay relation %q descriptor", ErrStateCorrupt, want.Name)
		}
		got.id = replication.RelationID(i + 1)
		got.localIndexes = want.indexes
		relations[i] = got
	}
	return relations, nil
}

// manifestRunBase is the generation the current run of metadata-only steps
// started from.
func (m *Machine) manifestRunBase() uint64 {
	if m.manifestFloorSet {
		return m.manifestBase
	}
	return m.binding.SchemaGeneration
}

func (m *Machine) lowestAdmissibleSchemaGeneration() uint64 {
	if m.manifestFloorSet {
		return m.manifestFloor
	}
	return m.binding.SchemaGeneration
}

func (m *Machine) manifestFloorRises(floor uint64) bool {
	return floor > m.lowestAdmissibleSchemaGeneration()
}
