package replicatedstate

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"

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
)

const (
	manifestTransitionFormat      uint16 = 0
	manifestTransitionHeaderBytes        = 240
	// MaxManifestTransitionBytes bounds one encoded record: it always fits in
	// one replicated command.
	MaxManifestTransitionBytes = replication.MaxCommandBytes

	manifestOverlayFormat      uint16 = 0
	manifestOverlayHeaderBytes        = 56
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
	Index           store.IndexDefinition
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
	t.Index.Kind = store.IndexKind(data[17])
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
	if (t.Op != ManifestAddLocalIndex && t.Op != ManifestDropLocalIndex) ||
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
	ordinal := int(t.Relation) - 1
	if ordinal < 0 || ordinal >= len(m.relations) || m.relations[ordinal].kind != RelationJSON {
		return manifestCandidate{}, fmt.Errorf("%w: relation %d", ErrManifestTransition, t.Relation)
	}
	current := m.relations[ordinal].localIndexes
	at := slices.IndexFunc(current, func(index store.IndexDefinition) bool { return index.Name == t.Index.Name })
	var indexes []store.IndexDefinition
	switch t.Op {
	case ManifestAddLocalIndex:
		if at >= 0 {
			return manifestCandidate{}, fmt.Errorf("%w: index %q exists", ErrManifestTransition, t.Index.Name)
		}
		var err error
		indexes, err = canonicalLocalIndexes(append(slices.Clone(current), t.Index))
		if err != nil {
			return manifestCandidate{}, errors.Join(ErrManifestTransition, err)
		}
	case ManifestDropLocalIndex:
		if at < 0 || current[at].Kind != t.Index.Kind || !slices.Equal(current[at].Paths, t.Index.Paths) {
			return manifestCandidate{}, fmt.Errorf("%w: index %q is not declared", ErrManifestTransition, t.Index.Name)
		}
		indexes = slices.Delete(slices.Clone(current), at, at+1)
		if len(indexes) == 0 {
			indexes = nil
		}
	default:
		return manifestCandidate{}, ErrManifestTransition
	}
	relations := slices.Clone(m.relations)
	relations[ordinal].localIndexes = indexes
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
// by manifest steps, so reopen and snapshot restore derive the live manifest
// without consulting any external catalog.
type manifestOverlay struct {
	floor      uint64
	generation uint64
	manifest   [sha256.Size]byte
	indexes    [][]store.IndexDefinition
}

func appendManifestOverlay(dst []byte, overlay manifestOverlay) ([]byte, error) {
	if overlay.floor == 0 || overlay.generation <= overlay.floor ||
		len(overlay.indexes) == 0 || len(overlay.indexes) > replication.MaxRelationsPerBundle {
		return dst, ErrManifestTransition
	}
	start := len(dst)
	dst = append(dst, make([]byte, manifestOverlayHeaderBytes)...)
	frame := dst[start:]
	binary.LittleEndian.PutUint16(frame[0:2], manifestOverlayFormat)
	binary.LittleEndian.PutUint16(frame[2:4], uint16(len(overlay.indexes)))
	binary.LittleEndian.PutUint64(frame[8:16], overlay.floor)
	binary.LittleEndian.PutUint64(frame[16:24], overlay.generation)
	copy(frame[24:56], overlay.manifest[:])
	for _, indexes := range overlay.indexes {
		if len(indexes) > math.MaxUint16 {
			return dst[:start], ErrManifestTransition
		}
		dst = binary.LittleEndian.AppendUint16(dst, uint16(len(indexes)))
		for _, index := range indexes {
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
	count := int(binary.LittleEndian.Uint16(data[2:4]))
	if overlay.floor == 0 || overlay.generation <= overlay.floor ||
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
	overlay.indexes = make([][]store.IndexDefinition, count)
	for relation := range overlay.indexes {
		n, ok := u16()
		if !ok {
			return manifestOverlay{}, fmt.Errorf("%w: overlay relation", ErrManifestTransition)
		}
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
		overlay.indexes[relation] = canonical
	}
	if len(body) != 0 {
		return manifestOverlay{}, fmt.Errorf("%w: overlay trailing bytes", ErrManifestTransition)
	}
	return overlay, nil
}

func manifestOverlayFor(candidate manifestCandidate, generation uint64) manifestOverlay {
	overlay := manifestOverlay{
		floor: candidate.floor, generation: generation, manifest: candidate.manifest,
		indexes: make([][]store.IndexDefinition, len(candidate.relations)),
	}
	for i := range candidate.relations {
		overlay.indexes[i] = candidate.relations[i].localIndexes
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
	row, err := appendManifestOverlay(nil, manifestOverlayFor(candidate, transition.ToSchemaGeneration()))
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
	next, rows, err := m.manifestTransitionState(meta, digest, transition, candidate)
	if err != nil {
		return raftmodel.Publication{}, m.fail(err)
	}
	// persistTransitionRows derives the placement digest from the live
	// bundle, so the candidate is installed first and restored on failure.
	priorRelations, priorManifest, priorContract := m.relations, m.manifestDigest, m.applyContract
	m.relations, m.manifestDigest, m.applyContract = candidate.relations, candidate.manifest, candidate.contract
	if err := m.persistTransitionRows(next, nil, commandPlan{}, rows); err != nil {
		m.relations, m.manifestDigest, m.applyContract = priorRelations, priorManifest, priorContract
		return raftmodel.Publication{}, m.fail(err)
	}
	m.manifestFloor, m.manifestFloorSet = candidate.floor, true
	return clonePublication(m.publication), nil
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
	case overlay.generation > generation || len(overlay.indexes) != len(m.relations) ||
		binding.SchemaGeneration < overlay.floor || binding.SchemaGeneration > generation:
		return false, fmt.Errorf("%w: manifest overlay generation", ErrStateCorrupt)
	}
	relations := slices.Clone(m.relations)
	for i := range relations {
		if relations[i].kind != RelationJSON && len(overlay.indexes[i]) != 0 {
			return false, fmt.Errorf("%w: manifest overlay relation kind", ErrStateCorrupt)
		}
		relations[i].localIndexes = overlay.indexes[i]
	}
	candidate, err := m.sealManifestCandidate(generation, relations)
	if err != nil {
		return false, err
	}
	if candidate.manifest != overlay.manifest {
		return false, fmt.Errorf("%w: manifest overlay digest", ErrStateCorrupt)
	}
	m.relations, m.manifestDigest, m.applyContract = candidate.relations, candidate.manifest, candidate.contract
	m.manifestFloor, m.manifestFloorSet = overlay.floor, true
	binding.SchemaGeneration = generation
	return true, nil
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
