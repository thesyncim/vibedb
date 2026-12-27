package replicatedstate

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	pb "go.etcd.io/raft/v3/raftpb"
)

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
	if t.Floor > m.lowestAdmissibleSchemaGeneration() && m.state.ActiveTransactionCount != 0 {
		return manifestCandidate{}, TransitionRefusedActiveTransactions,
			fmt.Errorf("%w: floor raise under %d active transaction(s)", ErrManifestTransition, m.state.ActiveTransactionCount)
	}
	if candidate.manifest != t.ToManifest || candidate.contract != t.ToApplyContract {
		return manifestCandidate{}, TransitionRefusedManifest,
			fmt.Errorf("%w: target manifest or apply contract", ErrManifestTransition)
	}
	// The overlay row describes the whole bundle; one that would not fit the
	// system table is refused here, by every replica alike, instead of
	// failing each at the same index.
	if size := candidate.overlaySize(); size > m.system.Limits.MaxDocumentBytes {
		return manifestCandidate{}, TransitionRefusedManifest,
			fmt.Errorf("%w: manifest overlay of %d bytes exceeds the system document bound", ErrManifestTransition, size)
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
		declarations := make([]store.IndexDefinition, len(current)+1)
		copy(declarations, current)
		declarations[len(current)] = t.Index
		indexes, err = canonicalLocalIndexes(declarations)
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
// relation takes the next slot and has no storage until the step applies.
func (m *Machine) deriveManifestRelations(t ManifestTransition) ([]relationTable, error) {
	if int(t.Relation) != len(m.relations)+1 {
		return nil, fmt.Errorf("%w: added relation slot %d", ErrManifestTransition, t.Relation)
	}
	for i := range m.relations {
		if m.relations[i].name == t.Target.Name {
			return nil, fmt.Errorf("%w: relation %q exists", ErrManifestTransition, t.Target.Name)
		}
	}
	spec := t.Target.relationTable(t.Relation)
	relations := make([]relationTable, len(m.relations)+1)
	copy(relations, m.relations)
	relations[len(m.relations)] = relationTable{
		id: spec.Relation, kind: spec.Kind, name: strings.Clone(spec.Name),
		target: spec.Target, globalIndex: spec.GlobalIndex,
	}
	return relations, nil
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
	return m.lowestAdmissibleSchemaGeneration(), m.binding.SchemaGeneration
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

// manifestTransitionState is the state and overlay row a step publishes.
func (m *Machine) manifestTransitionState(
	meta raftmodel.ApplyMeta,
	digest [sha256.Size]byte,
	transition ManifestTransitionView,
	candidate manifestCandidate,
) (State, []transactionRowMutation, error) {
	row, err := candidate.appendOverlay(nil, m.manifestRunBase(), transition.ToSchemaGeneration())
	if err != nil {
		return State{}, nil, err
	}
	next := m.nextState(meta, RecordManifest, digest)
	next.Binding.SchemaGeneration = transition.ToSchemaGeneration()
	next.ApplyContractDigest = candidate.contract
	next.DataChainDigest = manifestTransitionDataChain(m.state.DataChainDigest, transition)
	next.ContentApplied = meta.Index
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

// applyManifestRelationStorage creates the storage of an added relation and
// binds the candidate to it.
func (m *Machine) applyManifestRelationStorage(applied uint64, t ManifestTransition, candidate *manifestCandidate) error {
	storage := m.options.RelationStorage
	if storage == nil {
		return fmt.Errorf("%w: no relation storage for a relation step", ErrInvalidOptions)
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
	if m.checkpointGroup != nil && !m.checkpointGroup.Owns(members) {
		return nil, durable.TxnLimits{}, fmt.Errorf("%w: checkpoint-group bundle ownership", ErrInvalidOptions)
	}
	if err := m.txnLog.ValidateTables(members); err != nil {
		return nil, durable.TxnLimits{}, fmt.Errorf("%w: transaction-log bundle binding: %w", ErrInvalidTable, err)
	}
	limits, err := grownBundleTxnLimits(m.system, relations, m.options)
	return members, limits, err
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
