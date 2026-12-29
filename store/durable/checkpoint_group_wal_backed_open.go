package durable

import (
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibekit/bytemap"
)

func (log *TxnLog) newWALBackedCheckpointGroup(
	members []NamedTable,
	options CheckpointGroupOptions,
	seed *CheckpointGroupSeed,
) (*CheckpointGroup, error) {
	adoptExisting := options.WALBackedAdoptExisting
	ordered, err := options.orderedMembers(members)
	if err != nil {
		return nil, err
	}
	var seedApplied uint64
	var seedState, seedMember [sha256.Size]byte
	if seed != nil {
		seedApplied, seedState, seedMember, err = prepareCheckpointGroupSeed(*seed, ordered)
		if err != nil {
			return nil, err
		}
	}
	if log == nil {
		return nil, fmt.Errorf("%w: nil transaction log", ErrCheckpointGroupOwned)
	}
	if err := log.validateTablesForMode(members, true, adoptExisting); err != nil {
		return nil, err
	}
	if checkpointGroupAfterInitialValidationHook != nil {
		checkpointGroupAfterInitialValidationHook()
	}
	checkpointGroupNamespaceLease.Lock()
	defer checkpointGroupNamespaceLease.Unlock()

	log.commitMu.Lock()
	defer log.commitMu.Unlock()
	if log.checkpointGroup != nil || log.checkpointGroupRetired {
		return nil, ErrCheckpointGroupOwned
	}
	if err := log.validateTablesForModeLocked(members, true, adoptExisting); err != nil {
		return nil, err
	}
	if log.marker != nil {
		if !adoptExisting {
			return nil, fmt.Errorf("%w: WAL-backed checkpoint group cannot share a minted transaction marker", ErrCheckpointGroupCorrupt)
		}
		if log.marker.NextSequence() != 1 {
			return nil, fmt.Errorf("%w: WAL-backed checkpoint group cannot adopt a non-empty transaction marker", ErrCheckpointGroupCorrupt)
		}
	}

	order, err := lockCheckpointActivation(ordered)
	if err != nil {
		return nil, err
	}
	defer unlockCheckpointMembershipTables(order)
	if err := log.claimCheckpointGroupCatalogLocked(ordered); err != nil {
		return nil, err
	}
	if checkpointGroupAfterDirectoryMembershipHook != nil {
		checkpointGroupAfterDirectoryMembershipHook()
	}

	if err := rejectCheckpointGroupCertificate(log.root); err != nil {
		log.fenceCheckpointGroupActivationLocked(order, err)
		return nil, err
	}
	var witnessed map[*Table]struct{}
	if seed != nil {
		witnessed = make(map[*Table]struct{}, len(seed.Images))
		for _, image := range seed.Images {
			if image.Table.Generation() != image.Generation {
				return nil, ErrCheckpointGroupSeedChanged
			}
			witnessed[image.Table] = struct{}{}
		}
	}
	for i := range ordered {
		member := &ordered[i]
		if err := options.checkMemberLane(member.name, member.collection); err != nil {
			return nil, err
		}
		_, imported := witnessed[member.collection]
		if member.collection.Len() != 0 && !imported && (!adoptExisting || member.collection != options.BootstrapTable) {
			return nil, fmt.Errorf(
				"%w: missing root vector beside non-empty member %q",
				ErrCheckpointGroupCorrupt, member.name,
			)
		}
	}

	groupID, err := resolveOrMintWALID(options.WALBackedGroupID, "group identity")
	if err != nil {
		return nil, err
	}
	lineage, err := resolveOrMintWALID(options.WALBackedLineage, "lineage")
	if err != nil {
		return nil, err
	}

	rvPath := filepath.Join(log.dir, ExactRootVectorFilename)
	rv, err := OpenExactRootVectorCheckpoint(rvPath, len(ordered))
	if err != nil {
		return nil, err
	}
	initialVector, err := appendWALBackedRootsLocked(
		nil, ordered, 1, walBackedCut(groupID, lineage, 0),
		RootVectorSeed{Applied: seedApplied, State: seedState, Member: seedMember},
	)
	if err != nil {
		return nil, errors.Join(err, rv.Close())
	}
	if err := rv.Publish(initialVector); err != nil {
		log.fenceCheckpointGroupActivationLocked(order, err)
		return nil, errors.Join(err, rv.Close())
	}
	// Publish succeeded and is durable on disk. Only now is it crash-safe to
	// detach and reclaim legacy .rjournal sidecars and the unused txn.vtm
	// marker: a crash before Publish leaves every legacy file intact, while a
	// crash after Publish reopens authoritatively from checkpoint.roots.
	if adoptExisting {
		if log.marker != nil {
			if err := log.marker.Close(); err != nil {
				log.fenceCheckpointGroupActivationLocked(order, err)
				return nil, errors.Join(err, rv.Close())
			}
			log.marker = nil
			if err := log.root.Remove(txnMarkerFilename); err != nil && !errors.Is(err, os.ErrNotExist) {
				log.fenceCheckpointGroupActivationLocked(order, err)
				return nil, errors.Join(err, rv.Close())
			}
		}
		for i := range ordered {
			if err := ordered[i].collection.adoptForWALLocked(); err != nil {
				log.fenceCheckpointGroupActivationLocked(order, err)
				return nil, errors.Join(err, rv.Close())
			}
		}
	}
	selected, floors, err := rv.Read()
	if err != nil {
		log.fenceCheckpointGroupActivationLocked(order, err)
		return nil, errors.Join(err, rv.Close())
	}
	if err := installWALBackedMemberFloors(ordered, floors); err != nil {
		log.fenceCheckpointGroupActivationLocked(order, err)
		return nil, errors.Join(err, rv.Close())
	}

	group := &CheckpointGroup{
		log:                  log,
		members:              ordered,
		namedMembers:         checkpointNamedMembers(ordered),
		opts:                 options,
		walBacked:            true,
		rootVectorCheckpoint: rv,
		walGroupID:           groupID,
		walLineage:           lineage,
		rootVectorSequence:   selected.Sequence,
		seedApplied:          seedApplied,
		seedState:            seedState,
		seedMember:           seedMember,
	}
	group.rebuildNameIndex()
	group.publishOwnershipLocked(order)
	return group, nil
}

// OpenTablesWithWALBackedCheckpointGroup reopens a fixed table set
// owned by a WAL-backed exact-root-vector CheckpointGroup. Every member is
// repaired to the exact durable InlineSuperblock recorded in checkpoint.roots
// so crash recovery before a physical checkpoint cleanly returns to the last
// durable CheckpointAppliedIndex for deterministic Raft WAL replay.
func OpenTablesWithWALBackedCheckpointGroup(
	dir string,
	txnOptions TxnLogOptions,
	requests []TransactionTableOpen,
	names []string,
	options CheckpointGroupOptions,
) ([]*Table, *TxnLog, *CheckpointGroup, error) {
	return openTablesWithWALBackedCheckpointGroupWithMembership(
		dir, txnOptions, requests, names, "", false, options, nil,
	)
}

func resolveOrMintWALID(id [sha256.Size]byte, label string) ([sha256.Size]byte, error) {
	if id != ([sha256.Size]byte{}) {
		return id, nil
	}
	if _, err := rand.Read(id[:]); err != nil {
		return id, fmt.Errorf("vibedb: mint WAL-backed %s: %w", label, err)
	}
	return id, nil
}

type walBackedOpenState struct {
	rv               *ExactRootVectorCheckpoint
	vector           RootVector
	floors           []RootVectorMemberFloor
	membershipRecord checkpointMembershipCertificate
	transitioning    bool
	sourceCert       checkpointGroupCertificate
}

type walBackedMemberTarget struct {
	member     RootVectorMember
	floor      uint64
	maxFileEnd uint64
}

func openTablesWithWALBackedCheckpointGroupWithMembership(
	dir string,
	txnOptions TxnLogOptions,
	requests []TransactionTableOpen,
	names []string,
	seedPendingMember string,
	snapshotTarget bool,
	options CheckpointGroupOptions,
	membershipAuthority *checkpointMembershipRecoveryAuthority,
) ([]*Table, *TxnLog, *CheckpointGroup, error) {
	if len(requests) != len(names) || len(requests) == 0 ||
		len(requests) > storeio.RootVectorMaxMembers {
		return nil, nil, nil, fmt.Errorf(
			"%w: checkpoint request/name membership", ErrTxnTable,
		)
	}
	if seedPendingMember != "" && !slices.Contains(names, seedPendingMember) {
		return nil, nil, nil, fmt.Errorf("%w: seed member %q is outside fixed membership", ErrTxnTable, seedPendingMember)
	}
	options.WALBacked = true
	options, err := options.normalized()
	if err != nil {
		return nil, nil, nil, err
	}
	log, err := newTxnLogDirectory(dir, txnOptions)
	if err != nil {
		return nil, nil, nil, err
	}
	if err := validateTransactionTableRequests(log.rootInfo, requests); err != nil {
		return nil, nil, nil, errors.Join(err, log.Close())
	}
	releaseNamespace, err := acquireCheckpointGroupRecoveryNamespace()
	if err != nil {
		return nil, nil, nil, errors.Join(err, log.Close())
	}
	defer releaseNamespace()

	adoptExisting := options.WALBackedAdoptExisting
	if err := validateWALBackedOpenSidecars(log, adoptExisting); err != nil {
		if errors.Is(err, ErrCheckpointGroupMissing) {
			if cleanErr := log.validateMissingCheckpointGroupActivation(requests, names, seedPendingMember, snapshotTarget, true); cleanErr != nil {
				return nil, nil, nil, errors.Join(cleanErr, log.Close())
			}
		}
		return nil, nil, nil, errors.Join(err, log.Close())
	}
	rvPath := filepath.Join(log.dir, ExactRootVectorFilename)
	state, err := openWALBackedRootVectorState(log, rvPath, requests, names, seedPendingMember, snapshotTarget, options, membershipAuthority)
	if err != nil {
		return nil, nil, nil, errors.Join(err, log.Close())
	}
	abort := func(collections []*Table, cause error) (
		[]*Table, *TxnLog, *CheckpointGroup, error,
	) {
		var cleanup error
		if state.rv != nil {
			cleanup = state.rv.Close()
		}
		cleanup = errors.Join(cleanup, closeTablesReverse(collections), log.Close())
		return nil, nil, nil, errors.Join(cause, cleanup)
	}

	targetsByDigest, recordMembersByDigest, err := buildWALBackedTargetMaps(state)
	if err != nil {
		return abort(nil, err)
	}
	collections, freshTarget, err := openWALBackedMemberTables(
		requests, names, targetsByDigest, recordMembersByDigest, adoptExisting, state.transitioning,
	)
	if err != nil {
		return abort(collections, err)
	}
	members, err := orderedCheckpointMembersValidated(log, collections, names, options)
	if err != nil {
		return abort(collections, err)
	}
	if state.transitioning {
		if err := finalizeWALBackedMembershipTransition(log, rvPath, &state, members, collections, freshTarget); err != nil {
			return abort(collections, err)
		}
	} else if membershipAuthority != nil {
		if err := log.validateSelectedCheckpointMembership(state.sourceCert, members, *membershipAuthority); err != nil {
			return abort(collections, err)
		}
	}
	group, err := attachOpenedWALBackedGroup(log, state, members, collections, options)
	if err != nil {
		return abort(collections, err)
	}
	return collections, log, group, nil
}

func validateWALBackedOpenSidecars(log *TxnLog, adoptExisting bool) error {
	if _, statErr := log.root.Lstat(ExactRootVectorFilename); errors.Is(statErr, os.ErrNotExist) {
		return ErrCheckpointGroupMissing
	} else if statErr != nil {
		return statErr
	}
	if _, statErr := log.root.Lstat(checkpointGroupFilename); statErr == nil {
		return fmt.Errorf("%w: conflicting legacy sidecar %q beside %s", ErrCheckpointGroupCorrupt, checkpointGroupFilename, ExactRootVectorFilename)
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return statErr
	}
	_, statErr := log.root.Lstat(txnMarkerFilename)
	if errors.Is(statErr, os.ErrNotExist) {
		return nil
	}
	if statErr != nil {
		return statErr
	}
	if !adoptExisting {
		return fmt.Errorf("%w: conflicting legacy sidecar %q beside %s", ErrCheckpointGroupCorrupt, txnMarkerFilename, ExactRootVectorFilename)
	}
	// A crash right after initial checkpoint.roots Publish and before
	// txn.vtm removal may leave an unused freshly-minted marker. Only an
	// empty marker (NextSequence == 1) may be removed here.
	marker, _, markerErr := storeio.OpenTxnMarker(
		filepath.Join(log.dir, txnMarkerFilename),
		storeio.TxnMarkerOptions{},
	)
	if markerErr != nil {
		return fmt.Errorf("%w: inspect leftover %s: %v", ErrCheckpointGroupCorrupt, txnMarkerFilename, markerErr)
	}
	nextSeq := marker.NextSequence()
	closeErr := marker.Close()
	if closeErr != nil || nextSeq != 1 {
		return errors.Join(
			fmt.Errorf("%w: non-empty legacy sidecar %q beside %s", ErrCheckpointGroupCorrupt, txnMarkerFilename, ExactRootVectorFilename),
			closeErr,
		)
	}
	if rmErr := log.root.Remove(txnMarkerFilename); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
		return rmErr
	}
	return syncTxnLogDirectory(log.root)
}

func openWALBackedRootVectorState(
	log *TxnLog,
	rvPath string,
	requests []TransactionTableOpen,
	names []string,
	seedPendingMember string,
	snapshotTarget bool,
	options CheckpointGroupOptions,
	membershipAuthority *checkpointMembershipRecoveryAuthority,
) (walBackedOpenState, error) {
	expectedMembers := len(requests)
	if membershipAuthority != nil {
		// During a membership transition, checkpoint.roots may still describe
		// the source membership with a different member count than requests.
		expectedMembers = 0
	}
	rv, err := OpenExactRootVectorCheckpoint(rvPath, expectedMembers)
	if err != nil {
		return walBackedOpenState{}, err
	}
	fail := func(cause error) (walBackedOpenState, error) {
		return walBackedOpenState{}, errors.Join(cause, rv.Close())
	}
	vector, floors, err := rv.Read()
	if err != nil {
		return fail(err)
	}
	if seedPendingMember != "" && vector.HasSeed() && vector.Seed.Member != sha256.Sum256([]byte(seedPendingMember)) {
		return fail(fmt.Errorf("%w: seed member mismatch", ErrCheckpointGroupCorrupt))
	}
	if snapshotTarget && vector.Seed.Applied <= 1 {
		return fail(ErrCheckpointGroupSeedChanged)
	}
	if options.WALBackedGroupID != ([sha256.Size]byte{}) && options.WALBackedGroupID != vector.Cut.GroupID {
		return fail(fmt.Errorf("%w: WAL-backed group ID mismatch", storeio.ErrRootVectorIdentity))
	}
	if options.WALBackedLineage != ([sha256.Size]byte{}) && options.WALBackedLineage != vector.Cut.Lineage {
		return fail(fmt.Errorf("%w: WAL-backed lineage mismatch", storeio.ErrRootVectorIdentity))
	}
	if !options.WALBackedAdoptExisting {
		for i := range requests {
			if requests[i].Options.Durability != DurabilityBufferedVisible ||
				requests[i].Options.RecoveryJournal ||
				requests[i].Options.SealedRecoveryJournalBytes != 0 {
				return fail(fmt.Errorf("%w: member %q requires journal-less buffered durability", ErrDatabaseTransactionUnsupportedLane, names[i]))
			}
		}
	}
	st := walBackedOpenState{
		rv:         rv,
		vector:     vector,
		floors:     floors,
		sourceCert: walBackedCertFromRootVector(vector),
	}
	if membershipAuthority != nil {
		if membershipAuthority.authorization == ([sha256.Size]byte{}) {
			return fail(ErrCheckpointMembershipTransition)
		}
		st.membershipRecord, err = log.openCheckpointMembershipCertificate()
		if err != nil || checkpointMembershipWitness(st.membershipRecord) != membershipAuthority.witness ||
			st.membershipRecord.authorization != membershipAuthority.authorization {
			return fail(errors.Join(ErrCheckpointMembershipTransition, err))
		}
		st.transitioning = st.membershipRecord.source == checkpointMembershipSourceDigest(st.sourceCert)
	}
	if err := log.settleCheckpointMemberIntents(vector.Members); err != nil {
		return fail(err)
	}
	if !st.transitioning && (len(vector.Members) != len(requests) || len(floors) != len(requests)) {
		return fail(fmt.Errorf("%w: root vector member count mismatch", ErrCheckpointGroupCorrupt))
	}
	return st, nil
}

func buildWALBackedTargetMaps(state walBackedOpenState) (map[[sha256.Size]byte]walBackedMemberTarget, map[[sha256.Size]byte]checkpointMembershipMember, error) {
	targetsByDigest := make(map[[sha256.Size]byte]walBackedMemberTarget, len(state.vector.Members))
	for i, member := range state.vector.Members {
		var floorGen, maxFileEnd uint64
		for _, floor := range state.floors {
			if floor.NameDigest == member.NameDigest && floor.StoreID == member.StoreID {
				floorGen = floor.Generation
				maxFileEnd = floor.MaxFileEnd
				break
			}
		}
		if floorGen == 0 {
			return nil, nil, fmt.Errorf("%w: missing floor for member %d", ErrCheckpointGroupCorrupt, i)
		}
		targetsByDigest[member.NameDigest] = walBackedMemberTarget{
			member: member, floor: floorGen, maxFileEnd: maxFileEnd,
		}
	}
	var recordMembersByDigest map[[sha256.Size]byte]checkpointMembershipMember
	if state.transitioning {
		recordMembersByDigest = make(map[[sha256.Size]byte]checkpointMembershipMember, len(state.membershipRecord.members))
		for _, recMember := range state.membershipRecord.members {
			recordMembersByDigest[recMember.nameDigest] = recMember
		}
	}
	return targetsByDigest, recordMembersByDigest, nil
}

func openWALBackedMemberTables(
	requests []TransactionTableOpen,
	names []string,
	targetsByDigest map[[sha256.Size]byte]walBackedMemberTarget,
	recordMembersByDigest map[[sha256.Size]byte]checkpointMembershipMember,
	adoptExisting, transitioningMembership bool,
) ([]*Table, []bool, error) {
	collections := make([]*Table, len(requests))
	freshTarget := make([]bool, len(requests))
	var seenNames bytemap.Set
	seenNames.Reserve(len(requests))
	seenStores := make(map[[16]byte]int, len(requests))
	for i := range requests {
		if names[i] == "" {
			return collections[:i], nil, ErrTableName
		}
		if !seenNames.AddString(names[i]) {
			return collections[:i], nil, fmt.Errorf("%w: duplicate member %q", ErrTxnTable, names[i])
		}
		digest := sha256.Sum256([]byte(names[i]))
		target, inSource := targetsByDigest[digest]
		isKeptMember := inSource
		if transitioningMembership {
			recMember, inRecord := recordMembersByDigest[digest]
			if !inRecord {
				return collections[:i], nil, ErrCheckpointMembershipTransition
			}
			isKeptMember = inSource && target.member.StoreID == recMember.storeID
		} else if !inSource {
			return collections[:i], nil, fmt.Errorf("%w: member %q not in root vector", ErrCheckpointGroupCorrupt, names[i])
		}
		collection, openErr := openWALBackedMemberTable(requests[i], target, isKeptMember, adoptExisting)
		if openErr != nil {
			if collection != nil {
				collections[i] = collection
				return collections[:i+1], nil, openErr
			}
			return collections[:i], nil, openErr
		}
		if !isKeptMember {
			freshTarget[i] = true
		}
		collections[i] = collection
		if err := checkDuplicateStoreID(seenStores, i, collection); err != nil {
			return collections[:i+1], nil, err
		}
	}
	return collections, freshTarget, nil
}

func openWALBackedMemberTable(
	req TransactionTableOpen,
	target walBackedMemberTarget,
	isKeptMember, adoptExisting bool,
) (*Table, error) {
	if isKeptMember {
		rootCopy := target.member.Root
		openOpts := req.Options
		sealedBytes := openOpts.SealedRecoveryJournalBytes
		if adoptExisting {
			openOpts.Durability = DurabilityBufferedVisible
			openOpts.RecoveryJournal = false
			openOpts.SealedRecoveryJournalBytes = 0
			openOpts.PortableSealedCapacity = false
		}
		collection, openErr := openTable(
			req.File, openOpts,
			collectionOpenConfig{
				checkpointGroupRecovery: true,
				exactRoot:               &rootCopy,
				exactRootStoreID:        target.member.StoreID,
				exactRecoveryFloor:      target.floor,
				exactRecoveryMaxFileEnd: target.maxFileEnd,
				skipRecoveryJournal:     adoptExisting,
			},
		)
		if openErr != nil {
			return nil, openErr
		}
		if adoptExisting {
			if sealedBytes != 0 {
				collection.options.SealedRecoveryJournalBytes = sealedBytes
			}
			collection.journalID = target.member.JournalID
			// Reclaim any leftover non-zero .rjournal left by a crash right
			// after initial checkpoint.roots Publish.
			if collection.file != nil {
				journalPath := RecoveryJournalPath(collection.file.Name())
				if info, stErr := os.Stat(journalPath); stErr == nil && info.Size() > 0 {
					if truncErr := os.Truncate(journalPath, 0); truncErr != nil && !errors.Is(truncErr, os.ErrNotExist) {
						return collection, truncErr
					}
				}
			}
		}
		return collection, nil
	}
	// Fresh target member added by a finalized membership transition.
	collection, openErr := openTable(
		req.File, req.Options,
		collectionOpenConfig{checkpointGroupRecovery: true},
	)
	if openErr != nil {
		return nil, openErr
	}
	if collection.Generation() == 0 ||
		collection.Generation() != collection.DurableGeneration() ||
		(collection.journal != nil && collection.journal.Cursor() != 0) ||
		!collection.canAdoptForWAL() {
		return collection, ErrCheckpointMembershipTransition
	}
	return collection, nil
}

func finalizeWALBackedMembershipTransition(
	log *TxnLog,
	rvPath string,
	state *walBackedOpenState,
	members []checkpointGroupMember,
	collections []*Table,
	freshTarget []bool,
) error {
	targetMembers, targetErr := checkpointMembershipMembersFromTables(members)
	if targetErr != nil || state.membershipRecord.target != checkpointMembershipTargetDigest(targetMembers) ||
		!slices.EqualFunc(state.membershipRecord.members, targetMembers, func(a, b checkpointMembershipMember) bool {
			return a == b
		}) {
		return errors.Join(ErrCheckpointMembershipTransition, targetErr)
	}
	if err := log.syncCheckpointMembershipCertificate(state.membershipRecord); err != nil {
		return err
	}
	if state.vector.Sequence > math.MaxUint64-2 {
		return ErrCheckpointGroupSequence
	}
	order := checkpointMembershipLockOrder(members)
	lockCheckpointMembershipTables(order)
	nextVector, vecErr := appendWALBackedRootsLocked(
		nil, members, state.vector.Sequence+1,
		walBackedCut(state.vector.Cut.GroupID, state.vector.Cut.Lineage, state.vector.Cut.Applied),
		state.vector.Seed,
	)
	unlockCheckpointMembershipTables(order)
	if vecErr != nil {
		return vecErr
	}
	newRV, replaceErr := log.replaceExactRootVectorAtomic(state.rv, rvPath, nextVector)
	state.rv = newRV
	if replaceErr != nil {
		return replaceErr
	}
	vector, floors, err := newRV.Read()
	if err != nil {
		return err
	}
	state.vector, state.floors = vector, floors
	// checkpoint.roots now authoritatively selects the target membership.
	// Adopt any newly added target members (detaching/truncating .rjournal).
	for i, isFresh := range freshTarget {
		if !isFresh {
			continue
		}
		c := collections[i]
		c.writer.Lock()
		adoptErr := c.adoptForWALLocked()
		c.writer.Unlock()
		if adoptErr != nil {
			return adoptErr
		}
	}
	return installWALBackedMemberFloors(members, floors)
}

func attachOpenedWALBackedGroup(
	log *TxnLog,
	state walBackedOpenState,
	members []checkpointGroupMember,
	collections []*Table,
	options CheckpointGroupOptions,
) (*CheckpointGroup, error) {
	vector := state.vector
	for _, collection := range collections {
		log.registerTable(collection)
	}
	txn := vector.Cut.Applied
	if vector.HasSeed() {
		txn = vector.Seed.Txn
	}
	group := &CheckpointGroup{
		log:                  log,
		members:              members,
		namedMembers:         checkpointNamedMembers(members),
		opts:                 options,
		walBacked:            true,
		rootVectorCheckpoint: state.rv,
		walGroupID:           vector.Cut.GroupID,
		walLineage:           vector.Cut.Lineage,
		rootVectorSequence:   vector.Sequence,
		applied:              vector.Cut.Applied,
		txn:                  txn,
		seedApplied:          vector.Seed.Applied,
		seedState:            vector.Seed.State,
		seedMember:           vector.Seed.Member,
	}
	group.rebuildNameIndex()
	group.certApplied.Store(vector.Cut.Applied)
	group.certTxn.Store(txn)
	group.foldedTxn.Store(txn)
	group.visibleApplied.Store(vector.Cut.Applied)
	group.visibleTxn.Store(txn)

	log.commitMu.Lock()
	if err := group.attachLocked(); err != nil {
		log.commitMu.Unlock()
		return nil, err
	}
	log.commitMu.Unlock()
	// A crash during an online index build can leave a member root naming
	// its staging region; nothing durable references it, so release it.
	for _, member := range members {
		if err := member.collection.releaseStagingRegionAtOpen(indexDDLOwner{group: group}); err != nil {
			return nil, err
		}
	}
	return group, nil
}

func (l *TxnLog) replaceExactRootVectorAtomic(
	current *ExactRootVectorCheckpoint,
	rvPath string,
	vector RootVector,
) (*ExactRootVectorCheckpoint, error) {
	tmpPath := filepath.Join(l.dir, walBackedMembershipTempFilename)
	tmpRV, err := openExactRootVectorCheckpoint(tmpPath, len(vector.Members), true)
	if errors.Is(err, os.ErrExist) {
		if removeErr := l.root.Remove(walBackedMembershipTempFilename); removeErr != nil && !errors.Is(removeErr, os.ErrNotExist) {
			return nil, errors.Join(removeErr, current.Close())
		}
		tmpRV, err = openExactRootVectorCheckpoint(tmpPath, len(vector.Members), true)
	}
	if err != nil {
		return nil, errors.Join(err, current.Close())
	}
	if err := tmpRV.publish(vector, vector.Sequence, true); err != nil {
		return nil, errors.Join(err, tmpRV.Close(), l.root.Remove(walBackedMembershipTempFilename), current.Close())
	}
	// On Unix the open descriptor and its writer lease follow the rename.
	// Keep both until publication so another opener cannot claim the new file.
	if runtime.GOOS == "windows" {
		if err := tmpRV.Close(); err != nil {
			return nil, errors.Join(err, l.root.Remove(walBackedMembershipTempFilename), current.Close())
		}
	}
	if err := current.Close(); err != nil {
		return nil, errors.Join(err, tmpRV.Close(), l.root.Remove(walBackedMembershipTempFilename))
	}
	if err := l.root.Rename(walBackedMembershipTempFilename, ExactRootVectorFilename); err != nil {
		return nil, errors.Join(err, tmpRV.Close(), l.root.Remove(walBackedMembershipTempFilename))
	}
	if err := syncTxnLogDirectory(l.root); err != nil {
		return nil, errors.Join(err, tmpRV.Close())
	}
	if runtime.GOOS == "windows" {
		return OpenExactRootVectorCheckpoint(rvPath, len(vector.Members))
	}
	tmpRV.path = rvPath
	if _, err := tmpRV.proveEntryLocked(); err != nil {
		return nil, errors.Join(err, tmpRV.Close())
	}
	return tmpRV, nil
}
