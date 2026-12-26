package replicatedstate

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/routegate"
	"github.com/thesyncim/vibedb/store/durable"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
	"math"
	"strings"
	"unicode/utf8"
)

type openInputs struct {
	binding         Binding
	bootstrap       []byte
	bootstrapDigest [sha256.Size]byte
	system          TableTarget
	userName        string
	user            TableTarget
	relations       []relationTable
	manifestDigest  [sha256.Size]byte
	members         []durable.NamedTable
	applyContract   [32]byte
	txnLog          *durable.TxnLog
	checkpointGroup *durable.CheckpointGroup
	options         Options
}

// Open validates and freezes one system table and exactly one user
// table. An empty system table represents a not-yet-installed static
// bootstrap and is valid only with an empty user table.
func Open(
	binding Binding,
	bootstrap *pb.Snapshot,
	system TableTarget,
	userSpec UserTable,
	txnLog *durable.TxnLog,
	options Options,
) (result *Machine, resultErr error) {
	return OpenBundle(
		binding, bootstrap, system,
		[]RelationTable{{
			Relation: 1, Kind: RelationJSON, Name: userSpec.Name, Target: userSpec.Target,
			LocalIndexes: userSpec.LocalIndexes,
		}},
		txnLog, options,
	)
}

// OpenBundle validates and freezes one hidden system table plus a dense,
// schema-generation-bound relation bundle. Every relation handle is included
// in the fixed transaction/checkpoint membership before committed input can be
// admitted.
func OpenBundle(
	binding Binding,
	bootstrap *pb.Snapshot,
	system TableTarget,
	relationSpecs []RelationTable,
	txnLog *durable.TxnLog,
	options Options,
) (result *Machine, resultErr error) {
	if len(relationSpecs) == 0 {
		return nil, ErrInvalidTable
	}
	prepared, err := prepareOpenInputs(
		binding, bootstrap, system,
		UserTable{Name: relationSpecs[0].Name, Target: relationSpecs[0].Target},
		txnLog, options, true,
	)
	if err != nil {
		return nil, err
	}
	relations, manifest, err := prepareRelationTables(binding, relationSpecs)
	if err != nil {
		return nil, err
	}
	contract, err := bundleApplyContractDigest(
		manifest, relations, options.MaxSessions, options.RetryWindow,
		options.RequestLedgerCapacityBytes, options.RequestLedgerCleanupReserveBytes,
		options.RequestLedgerRange,
		routeGateRecordLimit(),
	)
	if err != nil {
		return nil, err
	}
	prepared.relations = relations
	prepared.manifestDigest = manifest
	prepared.applyContract = contract
	prepared.members = make([]durable.NamedTable, 1, len(relations)+1)
	prepared.members[0] = durable.NamedTable{
		Name: systemTableName, Table: system.Table,
	}
	for i := range relations {
		prepared.members = append(prepared.members, durable.NamedTable{
			Name: relations[i].name, Table: relations[i].target.Table,
		})
	}
	if target := options.TransitionCaptureTarget; target.Table != nil || target.Name != "" {
		if !validReservedTransitionCaptureTarget(target, system, relations) {
			return nil, ErrTransitionCapture
		}
		prepared.members = append(prepared.members, durable.NamedTable{
			Name: target.Name, Table: target.Table,
		})
	}
	if options.CheckpointGroup != nil && !options.CheckpointGroup.Owns(prepared.members) {
		return nil, fmt.Errorf("%w: checkpoint-group bundle ownership", ErrInvalidOptions)
	}
	if err := txnLog.ValidateTables(prepared.members); err != nil {
		return nil, fmt.Errorf("%w: transaction-log bundle binding: %w", ErrInvalidTable, err)
	}
	// The bundle, not the caller, decides the transaction profile: a
	// metadata-only step may have grown it past the limits the caller
	// persisted when the replica was provisioned.
	if options.TxnLimits, err = grownBundleTxnLimits(system, relations, options); err != nil {
		return nil, fmt.Errorf("%w: bundle transaction profile", err)
	}
	prepared.options.TxnLimits = options.TxnLimits
	binding, system = prepared.binding, prepared.system
	userName := prepared.userName
	bootstrapDigest := prepared.bootstrapDigest
	m := newMachineFromOpenInputs(prepared)
	// Open binds the machine to the group's durable cut: the state it reads
	// must be the state recovery would reopen. A snapshot cut is device-silent
	// and may sit above the certificate, so certify an uncertified visible
	// suffix first instead of relying on the read to do it.
	if m.checkpointGroup != nil {
		if err := m.checkpointGroup.CertifyVisible(); err != nil {
			return nil, err
		}
	}
	cut, err := durable.SnapshotTables(prepared.members)
	if err != nil {
		return nil, err
	}
	defer func() {
		if closeErr := cut.Close(); closeErr != nil {
			result = nil
			resultErr = errors.Join(resultErr, closeErr)
		}
	}()
	userSnapshot, ok := cut.Table(userName)
	if !ok || userSnapshot == nil {
		return nil, fmt.Errorf("%w: missing user snapshot", ErrInconsistentSnapshot)
	}
	imageGeneration := userSnapshot.Generation()
	if imageGeneration == 0 {
		return nil, fmt.Errorf("%w: missing user image generation", ErrInconsistentSnapshot)
	}
	earlySystem, ok := cut.Table(systemTableName)
	if !ok || earlySystem == nil {
		return nil, fmt.Errorf("%w: missing system snapshot", ErrInconsistentSnapshot)
	}
	declaredManifest, err := m.adoptManifestOverlay(earlySystem, &binding)
	if err != nil {
		return nil, err
	}
	if declaredManifest {
		prepared.binding.SchemaGeneration = binding.SchemaGeneration
		prepared.relations, prepared.manifestDigest, prepared.applyContract =
			m.relations, m.manifestDigest, m.applyContract
	}
	var importedIncrementalImage [sha256.Size]byte
	if options.SchemaImageAudit != nil && !options.SchemaImageAudit.matches(binding, m.manifestDigest, m.relations) {
		return nil, ErrSchemaTransition
	}
	for i := range m.relations {
		snapshot, exists := cut.Table(m.relations[i].name)
		if !exists || snapshot == nil || snapshot.Generation() == 0 {
			return nil, fmt.Errorf("%w: missing relation snapshot", ErrInconsistentSnapshot)
		}
		indexErr := error(nil)
		if declaredManifest {
			indexErr = validateDeclaredIndexCatalog(snapshot.AppendIndexes(nil), m.relations[i].localIndexes)
		} else {
			indexErr = validateRelationIndexCatalog(snapshot, m.relations[i].localIndexes)
		}
		if err := indexErr; err != nil {
			return nil, fmt.Errorf("relation %d index catalog: %w", m.relations[i].id, err)
		}
		var relationImage [sha256.Size]byte
		var placement relationPlacementAccumulator
		var relationErr error
		if options.SchemaImageAudit != nil {
			relationImage = options.SchemaImageAudit.images[i].root
			placement = options.SchemaImageAudit.images[i].placement
		} else if len(m.relations) == 1 {
			relationImage, importedIncrementalImage, placement, relationErr =
				openedRelationImageDigests(&m.relations[i], snapshot, binding.OwnedRange)
		} else {
			relationImage, placement, relationErr = openedRelationImageDigest(
				&m.relations[i], snapshot, binding.OwnedRange,
			)
		}
		if relationErr != nil {
			return nil, fmt.Errorf("relation %d image: %w", m.relations[i].id, relationErr)
		}
		m.relations[i].openedImage = relationImage
		m.relations[i].openedGen = snapshot.Generation()
		m.relations[i].placement = placement
		m.relations[i].placementGen = snapshot.Generation()
	}
	imageDigest, err := canonicalRelationImageDigest(m.relations)
	if err != nil {
		return nil, err
	}
	seedDigest, err := dataChainSeedDigest(prepared.applyContract, imageDigest)
	if err != nil {
		return nil, fmt.Errorf("user collection %q: %w", userName, err)
	}
	systemSnapshot, ok := cut.Table(systemTableName)
	if !ok || systemSnapshot == nil {
		return nil, fmt.Errorf("%w: missing system snapshot", ErrInconsistentSnapshot)
	}
	openedTransactions := scannedTransactions{resumeLedgerBootstrap: options.ResumeLedgerBootstrap}
	state, present, sessionCount, slotCount, authorityCount, openedRouteGate, err := scanSessionSystemSnapshot(
		systemSnapshot, options.MaxSessions, options.RetryWindow,
		options.RequestLedgerCapacityBytes, options.RequestLedgerCleanupReserveBytes,
		options.RequestLedgerRange, m.routeGateMaxRecords, &openedTransactions,
	)
	if err != nil {
		return nil, err
	}
	if options.SchemaImageAudit != nil && (!present || state.LastKind != RecordSchema ||
		!options.SchemaImageAudit.matches(binding, m.manifestDigest, m.relations)) {
		return nil, ErrSchemaTransition
	}
	if !present {
		if options.SchemaSourceRecovery != nil {
			return nil, ErrSchemaTransition
		}
		if m.checkpointGroup != nil && m.checkpointGroup.CheckpointAppliedIndex() != 0 {
			return nil, fmt.Errorf(
				"%w: empty system at checkpoint cut %d",
				ErrStateCorrupt, m.checkpointGroup.CheckpointAppliedIndex(),
			)
		}
		if options.TransitionCapture != nil {
			return nil, ErrTransitionCapture
		}
		relationRowsPresent := false
		for i := range m.relations {
			snapshot, _ := cut.Table(m.relations[i].name)
			relationRowsPresent = relationRowsPresent || snapshot.Len() != 0
		}
		if options.BootstrapRows != 0 && len(m.relations) == 1 {
			snapshot, _ := cut.Table(m.relations[0].name)
			if snapshot.Len() != options.BootstrapRows {
				return nil, ErrStateCorrupt
			}
			relationRowsPresent = false
		}
		if sessionCount != 0 || slotCount != 0 || relationRowsPresent {
			return nil, fmt.Errorf("%w: uninitialized system with durable rows", ErrStateCorrupt)
		}
		m.state = State{
			Binding: binding, DataChainDigest: seedDigest,
			ApplyContractDigest: prepared.applyContract,
			ConfState:           new(pb.ConfState), BootstrapDigest: bootstrapDigest,
		}
		m.state.RelationPlacementDigest = relationPlacementStateDigest(
			binding.SchemaGeneration, m.manifestDigest, m.relations,
		)
		m.publication = raftmodel.Publication{DataChainDigest: seedDigest, ConfState: new(pb.ConfState)}
		m.openedImageDigest = imageDigest
		m.openedImageGeneration = imageGeneration
		for i := range m.relations {
			m.relations[i].openedApplied = 0
			m.relations[i].placementApplied = 0
		}
		m.routeGate = openedRouteGate
		return m, nil
	}
	if m.checkpointGroup != nil && m.checkpointGroup.SeedStateAuthoritative() {
		if seedApplied, seeded := m.checkpointGroup.SeedAppliedIndex(); seeded &&
			state.Applied == seedApplied {
			envelope, encodeErr := AppendState(nil, state)
			if encodeErr != nil {
				return nil, encodeErr
			}
			matched, seedErr := m.checkpointGroup.ValidateSeedState(
				state.Applied, systemTableName, envelope,
			)
			// The seed is the exact source state at its artifact cut. A live
			// source may most recently have applied a normal/session or
			// configuration entry. The required same-index InstallSnapshot
			// transition preserves that entry kind while binding the new
			// snapshot-base digest.
			if seedErr != nil || !matched {
				return nil, errors.Join(
					fmt.Errorf("%w: imported state seed commitment", ErrStateCorrupt),
					seedErr,
				)
			}
		}
	}
	if m.checkpointGroup != nil &&
		(state.Applied != m.checkpointGroup.CheckpointAppliedIndex() ||
			state.Applied != m.checkpointGroup.AppliedIndex()) {
		return nil, fmt.Errorf(
			"%w: state applied %d disagrees with checkpoint cut %d",
			ErrStateCorrupt, state.Applied,
			m.checkpointGroup.CheckpointAppliedIndex(),
		)
	}
	sourceRecovery := options.SchemaSourceRecovery != nil
	if state.BootstrapDigest != bootstrapDigest || state.SessionCount != sessionCount ||
		state.SessionSlotCount != slotCount || state.AuthorityBindingCount != authorityCount ||
		state.SessionCount > options.MaxSessions {
		return nil, fmt.Errorf("%w: persisted publication bootstrap_match=%v sessions=%d/%d slots=%d/%d authorities=%d/%d max_sessions=%d",
			ErrStateCorrupt, state.BootstrapDigest == bootstrapDigest, state.SessionCount, sessionCount,
			state.SessionSlotCount, slotCount, state.AuthorityBindingCount, authorityCount, options.MaxSessions)
	}
	if sourceRecovery {
		if err := m.validateOpenedSchemaSource(state, prepared); err != nil {
			return nil, err
		}
	}
	if !sourceRecovery && (!bindingMatchesFenceOrigin(binding, state) ||
		state.ApplyContractDigest != prepared.applyContract ||
		state.RelationPlacementDigest != relationPlacementStateDigest(
			state.Binding.SchemaGeneration, m.manifestDigest, m.relations,
		)) {
		return nil, fmt.Errorf("%w: persisted publication binding_match=%v apply_contract_match=%v placement_match=%v",
			ErrStateCorrupt, bindingMatchesFenceOrigin(binding, state), state.ApplyContractDigest == prepared.applyContract,
			state.RelationPlacementDigest == relationPlacementStateDigest(state.Binding.SchemaGeneration, m.manifestDigest, m.relations))
	}
	if state.LastKind == RecordSchema && !sourceRecovery {
		if err := validateOpenedSchemaTransition(
			state, binding, prepared.manifestDigest, prepared.applyContract, options,
		); err != nil {
			return nil, err
		}
	}
	if state.LastKind == RecordStaticSnapshot {
		if len(m.relations) == 1 && options.SchemaImageAudit == nil && state.Applied == 1 && !m.relations[0].placement.enabled && m.relations[0].kind != RelationGlobalIndex {
			m.bootstrapSum = importedIncrementalImage
			if state.DataChainDigest != seedDigest {
				// A promoted seed is independently checked against the row accumulator
				// computed during the normal open audit. Keep the canonical snapshot
				// image digest for subsequent snapshot exports.
				seedDigest, err = dataChainSeedDigest(prepared.applyContract, bootstrapImageDigest(importedIncrementalImage, userSnapshot.Len()))
				if err != nil {
					return nil, err
				}
			}
		}
		if state.DataChainDigest != seedDigest {
			return nil, fmt.Errorf("%w: persisted base data-chain seed", ErrStateCorrupt)
		}
	}
	if state.LastKind == RecordImportedSnapshot && state.DataChainDigest != seedDigest {
		incrementalSeed, incrementalErr := dataChainSeedDigest(
			prepared.applyContract, importedIncrementalImage,
		)
		if incrementalErr != nil || state.DataChainDigest != incrementalSeed {
			return nil, fmt.Errorf("%w: persisted imported data-chain seed", ErrStateCorrupt)
		}
		imageDigest = importedIncrementalImage
		m.relations[0].openedImage = importedIncrementalImage
	}
	if state.LastKind == RecordStaticSnapshot &&
		(state.LastEntryDigest != bootstrapDigest ||
			!proto.Equal(state.ConfState, bootstrap.GetMetadata().GetConfState())) {
		return nil, fmt.Errorf("%w: static publication differs from bootstrap", ErrStateCorrupt)
	}
	m.state = state
	m.openedImageDigest = imageDigest
	m.openedImageApplied = state.Applied
	m.openedImageGeneration = imageGeneration
	for i := range m.relations {
		m.relations[i].openedApplied = state.Applied
		m.relations[i].placementApplied = state.Applied
	}
	m.binding = state.Binding
	m.publishLogicalEpochs(state.Binding)
	m.distribution = []byte(state.Binding.Distribution)
	m.shard = []byte(state.Binding.Shard)
	m.ledgerImporting.Store(ledgerImportActive(openedRouteGate.Status()))
	m.initialized = true
	m.preparedHolds.reset(openedTransactions.prepared)
	m.retiredTransactions.reset(openedTransactions.retired)
	m.publication = m.publicationFromState(state)
	m.transactionIntents = openedTransactions.intents
	m.transactionIntentKeys = openedTransactions.intentKeys
	activeActivation := openedTransactions.activation
	activationRow := activeActivation != nil
	var retiredCaptureActivation *SplitCaptureActivation
	if activeActivation != nil &&
		activeActivation.Command.BindingDigest != SplitCaptureBindingDigest(state.Binding) {
		if m.reservedCaptureTarget.Table != nil && m.reservedCaptureTarget.Table.Len() > 1 {
			_, finished, finishErr := m.reservedCaptureTarget.Table.AppendRaw(nil, captureFinishSentinelKey[:])
			if finishErr != nil {
				return nil, finishErr
			}
			if !finished {
				retiredCaptureActivation = activeActivation
			}
		}
		activeActivation = nil
	}
	m.splitCaptureActivation = activeActivation
	m.routeGate = openedRouteGate
	m.syncRouteGateHolds(state.ActiveTransactionCount)
	if sourceRecovery {
		m.schemaTransitioned = true
		return m, nil
	}
	if options.candidateProof {
		m.captureDeferred = activationRow
		return m, nil
	}
	if activeActivation != nil {
		if options.TransitionCaptureFactory == nil || options.TransitionCapture != nil {
			return nil, ErrSplitCaptureActivation
		}
		capture, captureErr := options.TransitionCaptureFactory(*activeActivation)
		if captureErr != nil || capture == nil {
			return nil, errors.Join(captureErr, ErrSplitCaptureActivation)
		}
		if m.reservedCaptureTarget.Table == nil &&
			capture.Target().Table != nil &&
			capture.Target().Name == TransitionCaptureTableName {
			if err := m.attachTransitionCaptureTargetLocked(capture.Target()); err != nil {
				return nil, err
			}
		}
		if err := m.beginTransitionCapture(capture); err != nil {
			return nil, err
		}
		m.splitCapture = capture
	} else if retiredCaptureActivation != nil {
		if options.TransitionCaptureFactory == nil || options.TransitionCapture != nil {
			return nil, ErrSplitCaptureActivation
		}
		capture, captureErr := options.TransitionCaptureFactory(*retiredCaptureActivation)
		if captureErr != nil || capture == nil {
			return nil, errors.Join(captureErr, ErrSplitCaptureActivation)
		}
		if m.reservedCaptureTarget.Table == nil &&
			capture.Target().Table != nil &&
			capture.Target().Name == TransitionCaptureTableName {
			if err := m.attachTransitionCaptureTargetLocked(capture.Target()); err != nil {
				return nil, err
			}
		}
		// Match retireSplitCaptureOnOwnershipEpochLocked: only finishable
		// captures stay attached past ownership-epoch seal.
		if _, finishable := capture.(FinishingTransitionCapture); finishable {
			if err := m.beginTransitionCapture(capture); err != nil {
				return nil, err
			}
			m.splitCapture = m.capture
		}
	} else if options.TransitionCapture != nil {
		if err := m.beginTransitionCapture(options.TransitionCapture); err != nil {
			return nil, err
		}
	}
	// Records under a split header that no activation row names belong to a
	// retired capture. They resume draining through apply rather than here:
	// a staged snapshot candidate must still match its manifest's capture
	// image when InstallSnapshot binds it.
	if !activationRow && m.capture == nil && m.recognizesSplitCaptureLocked() {
		m.retiredCaptureBacklog = true
	}
	return m, nil
}

func validateOpenedSchemaTransition(
	state State,
	binding Binding,
	manifest, contract [sha256.Size]byte,
	options Options,
) error {
	transition, err := OpenSchemaTransition(options.SchemaTransition)
	witness := options.SchemaMembershipWitness
	meta := raftmodel.ApplyMeta{
		Index: state.Applied, Term: state.LastTerm, Type: state.LastEntryType,
	}
	if err != nil {
		return errors.Join(ErrSchemaTransition, err)
	}
	legacyReplicaLocalCommand := transition.MembershipSequence == witness.Sequence &&
		transition.MembershipSource == witness.Source && transition.MembershipTarget == witness.Target
	checks := []struct {
		ok   bool
		name string
	}{
		{normalEntryDigest(meta, options.SchemaTransition) == state.LastEntryDigest || legacyReplicaLocalCommand, "last entry digest"},
		{schemaTransitionBinding(transition) == binding, "target binding"},
		{transition.ToManifest == manifest, "relation manifest"},
		{transition.ToApplyContract == contract, "apply contract"},
		{transition.ToPlacementDigest == state.RelationPlacementDigest, "relation placement"},
		{witness.Sequence != 0, "local membership sequence"},
		{witness.Source != ([sha256.Size]byte{}), "local membership source"},
		{witness.Target != ([sha256.Size]byte{}), "local membership target"},
		{transition.AuthorizationDigest == options.SchemaAuthorizationDigest, "authorization"},
		{transition.CatalogCASDigest == options.SchemaCatalogCASDigest, "catalog CAS"},
	}
	for _, check := range checks {
		if !check.ok {
			return fmt.Errorf("%w: %s", ErrSchemaTransition, check.name)
		}
	}
	return nil
}

func newMachineFromOpenInputs(prepared openInputs) *Machine {
	binding := prepared.binding
	routeGateMax := routeGateRecordLimit()
	gate, _ := routegate.NewMachine(1, routeGateMax)
	return &Machine{
		binding: binding, bootstrap: prepared.bootstrap,
		bootstrapDigest: prepared.bootstrapDigest, system: prepared.system,
		userName: prepared.userName, user: prepared.user,
		relations: prepared.relations, manifestDigest: prepared.manifestDigest,
		members:      prepared.members,
		distribution: []byte(binding.Distribution), shard: []byte(binding.Shard),
		applyContract: prepared.applyContract,
		dataChainHash: newDataChainHasher(),
		entryHasher:   normalEntryHasher{h: sha256.New()},
		txnLog:        prepared.txnLog, checkpointGroup: prepared.checkpointGroup,
		options:   prepared.options,
		routeGate: gate, routeGateMaxRecords: routeGateMax,
		reservedCaptureTarget: prepared.options.TransitionCaptureTarget,
		transitionMembers:     make([]durable.NamedTable, 0, len(prepared.relations)+2),
	}
}

func routeGateRecordLimit() uint64 {
	// Every command mutates at most one pin row, so physical transaction
	// geometry does not constrain concurrent participants. The only retained
	// bound is the exact 64 MiB canonical gate-image ceiling.
	return routegate.MaxRetainedRecords
}

func prepareOpenInputs(
	binding Binding,
	bootstrap *pb.Snapshot,
	system TableTarget,
	userSpec UserTable,
	txnLog *durable.TxnLog,
	options Options,
	deferBundleMembership bool,
) (openInputs, error) {
	if err := binding.validate(); err != nil {
		return openInputs{}, err
	}
	if err := options.validate(); err != nil {
		return openInputs{}, err
	}
	if err := system.validate(); err != nil {
		return openInputs{}, fmt.Errorf("system collection: %w", err)
	}
	if system.Validation != ValidationOpaqueBinary ||
		system.ValidationDigest != ([32]byte{}) || system.Validator != nil ||
		system.ObserveMutationAttempt != nil {
		return openInputs{}, fmt.Errorf(
			"%w: system collection requires opaque binary validation", ErrInvalidTable,
		)
	}
	if txnLog == nil {
		return openInputs{}, fmt.Errorf("%w: nil transaction log", ErrInvalidOptions)
	}
	userName, user := userSpec.Name, userSpec.Target
	if userName == "" || userName == systemTableName ||
		len(userName) > replication.MaxTableBytes || !utf8.ValidString(userName) ||
		strings.IndexByte(userName, 0) >= 0 {
		return openInputs{}, fmt.Errorf("%w: user collection name", ErrInvalidTable)
	}
	if err := user.validate(); err != nil {
		return openInputs{}, fmt.Errorf("user collection %q: %w", userName, err)
	}
	if user.Validation != ValidationDeterministicMutation {
		return openInputs{}, fmt.Errorf(
			"user collection %q: %w: deterministic validation is required",
			userName, ErrInvalidTable,
		)
	}
	if user.Limits.MaxKeyBytes > replication.MaxMutationKeyBytes ||
		user.Limits.MaxDocumentBytes > replication.MaxMutationValueBytes ||
		user.Limits.MaxDistinctMutations > MaxDistinctMutations {
		return openInputs{}, fmt.Errorf(
			"%w: user limits exceed the command profile", ErrInvalidTable,
		)
	}
	if user.Table == system.Table {
		return openInputs{}, fmt.Errorf(
			"%w: system and user handles alias", ErrInvalidTable,
		)
	}
	if options.CheckpointGroup != nil && !deferBundleMembership &&
		options.TransitionCapture != nil {
		return openInputs{}, fmt.Errorf(
			"%w: checkpoint-group capture startup", ErrInvalidOptions,
		)
	}
	requiredSystem, limitsOK := RequiredSystemTableLimits(
		options.RetryWindow, options.RequestLedgerRange.enabled(),
	)
	if !limitsOK || system.Limits.MaxKeyBytes < requiredSystem.MaxKeyBytes ||
		system.Limits.MaxDocumentBytes < requiredSystem.MaxDocumentBytes ||
		system.Limits.MaxDistinctMutations < requiredSystem.MaxDistinctMutations ||
		system.Limits.MaxBatchBytes < requiredSystem.MaxBatchBytes {
		return openInputs{}, fmt.Errorf(
			"%w: system collection cannot hold bounded records", ErrInvalidTable,
		)
	}
	maxUserBatchBytes := min(user.Limits.MaxBatchBytes, replication.MaxCommandBytes)
	requiredTxnBytes, ok := checkedTxnBytes(maxUserBatchBytes, requiredSystem.MaxBatchBytes)
	if !ok {
		return openInputs{}, fmt.Errorf(
			"%w: transaction byte proof overflows", ErrInvalidOptions,
		)
	}
	if options.TxnLimits.MaxDocuments < max(
		user.Limits.MaxDistinctMutations+4,
		requiredSystem.MaxDistinctMutations,
	) ||
		options.TxnLimits.MaxBytes < requiredTxnBytes {
		return openInputs{}, fmt.Errorf(
			"%w: transaction limits do not cover the frozen apply profile", ErrInvalidOptions,
		)
	}
	bootstrapBytes, bootstrapDigest, err := validateBootstrap(bootstrap)
	if err != nil {
		return openInputs{}, err
	}
	binding.Distribution = strings.Clone(binding.Distribution)
	binding.Shard = strings.Clone(binding.Shard)
	prepared := openInputs{
		binding: binding, bootstrap: bootstrapBytes, bootstrapDigest: bootstrapDigest,
		system: system, userName: strings.Clone(userName), user: user,
		txnLog: txnLog, checkpointGroup: options.CheckpointGroup, options: options,
	}
	if !deferBundleMembership {
		relations, manifest, relationErr := prepareRelationTables(binding, []RelationTable{{
			Relation: 1, Kind: RelationJSON, Name: userName, Target: user,
			LocalIndexes: userSpec.LocalIndexes,
		}})
		if relationErr != nil {
			return openInputs{}, relationErr
		}
		prepared.relations = relations
		prepared.manifestDigest = manifest
		prepared.applyContract, relationErr = bundleApplyContractDigest(
			manifest, relations, options.MaxSessions, options.RetryWindow,
			options.RequestLedgerCapacityBytes, options.RequestLedgerCleanupReserveBytes,
			options.RequestLedgerRange,
			routeGateRecordLimit(),
		)
		if relationErr != nil {
			return openInputs{}, relationErr
		}
		prepared.members = []durable.NamedTable{
			{Name: systemTableName, Table: system.Table},
			{Name: userName, Table: user.Table},
		}
		if target := options.TransitionCaptureTarget; target.Table != nil || target.Name != "" {
			if !validReservedTransitionCaptureTarget(target, system, relations) {
				return openInputs{}, ErrTransitionCapture
			}
			prepared.members = append(prepared.members, durable.NamedTable{
				Name: target.Name, Table: target.Table,
			})
		}
		if options.CheckpointGroup != nil && !options.CheckpointGroup.Owns(prepared.members) {
			return openInputs{}, fmt.Errorf(
				"%w: checkpoint-group ownership", ErrInvalidOptions,
			)
		}
		if err := txnLog.ValidateTables(prepared.members); err != nil {
			return openInputs{}, fmt.Errorf(
				"%w: transaction-log binding: %w", ErrInvalidTable, err,
			)
		}
		if err := validateBundleTransactionProfile(system, relations, options); err != nil {
			return openInputs{}, fmt.Errorf("%w: transaction profile", err)
		}
	}
	return prepared, nil
}

// bindingAdvancesFrom permits reopen through the write-once SQL/WAL binding
// after one or more replicated intact-shard ownership transitions. Immutable
// allocation identity and policy/schema fences remain exact. The three serving
// coordinates must advance together by the same distance because the sole
// ownership control grammar increments each exactly once per committed move.
func bindingAdvancesFrom(initial, current Binding) bool {
	if initial.ClusterID != current.ClusterID ||
		initial.ClusterIncarnation != current.ClusterIncarnation ||
		initial.TopologyRecoveryEpoch != current.TopologyRecoveryEpoch ||
		initial.Distribution != current.Distribution || initial.Shard != current.Shard ||
		initial.AllocationGeneration != current.AllocationGeneration ||
		initial.ShardIncarnation != current.ShardIncarnation || initial.GroupID != current.GroupID ||
		initial.ActivePolicyGeneration != current.ActivePolicyGeneration ||
		initial.ProtectionEpoch != current.ProtectionEpoch ||
		initial.SchemaGeneration != current.SchemaGeneration ||
		!ownershipRangeContains(initial.OwnedRange, current.OwnedRange) ||
		current.OwnershipEpoch < initial.OwnershipEpoch ||
		current.RoutingVersion < initial.RoutingVersion ||
		current.RouteGeneration < initial.RouteGeneration {
		return false
	}
	delta := current.OwnershipEpoch - initial.OwnershipEpoch
	return (delta != 0 || current.OwnedRange == initial.OwnedRange) &&
		current.RoutingVersion-initial.RoutingVersion == delta &&
		current.RouteGeneration-initial.RouteGeneration == delta
}

func checkedTxnBytes(userBatchBytes, systemBatchBytes int) (int64, bool) {
	if userBatchBytes < 0 || systemBatchBytes < 0 {
		return 0, false
	}
	userBytes, systemBytes := int64(userBatchBytes), int64(systemBatchBytes)
	if userBytes > math.MaxInt64-systemBytes {
		return 0, false
	}
	return userBytes + systemBytes, true
}

func validateBootstrap(snapshot *pb.Snapshot) ([]byte, [32]byte, error) {
	if snapshot == nil || snapshot.GetMetadata() == nil ||
		snapshot.GetMetadata().GetIndex() != 1 || snapshot.GetMetadata().GetTerm() != 1 ||
		len(snapshot.GetData()) > MaxStaticBootstrapBytes ||
		(len(snapshot.GetData()) >= len(snapshotBaseMagic) &&
			bytes.Equal(snapshot.GetData()[:len(snapshotBaseMagic)], snapshotBaseMagic[:])) ||
		len(snapshot.ProtoReflect().GetUnknown()) != 0 ||
		len(snapshot.GetMetadata().ProtoReflect().GetUnknown()) != 0 {
		return nil, [32]byte{}, ErrStaticSnapshotOnly
	}
	conf := snapshot.GetMetadata().GetConfState()
	if conf == nil || len(conf.ProtoReflect().GetUnknown()) != 0 {
		return nil, [32]byte{}, ErrStaticSnapshotOnly
	}
	if conf.GetAutoLeave() || len(conf.GetVotersOutgoing()) != 0 ||
		len(conf.GetLearnersNext()) != 0 ||
		len(conf.GetVoters())+len(conf.GetLearners()) > MaxStaticBootstrapMembers {
		return nil, [32]byte{}, ErrStaticSnapshotOnly
	}
	if err := raftmodel.ValidateConfState(conf, 1); err != nil {
		return nil, [32]byte{}, fmt.Errorf("%w: %v", ErrStaticSnapshotOnly, err)
	}
	encoded, err := proto.MarshalOptions{Deterministic: true}.Marshal(snapshot)
	if err != nil || len(encoded) > MaxStaticBootstrapEnvelopeBytes {
		return nil, [32]byte{}, ErrStaticSnapshotOnly
	}
	h := sha256.New()
	_, _ = h.Write(bootstrapDigestDomain)
	_, _ = h.Write(encoded)
	var digest [32]byte
	_ = h.Sum(digest[:0])
	return encoded, digest, nil
}
