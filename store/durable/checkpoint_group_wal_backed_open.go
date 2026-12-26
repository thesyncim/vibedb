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

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/storeio"
)

func newWALBackedCheckpointGroup(
	log *TxnLog,
	members []NamedTable,
	options CheckpointGroupOptions,
	seed *CheckpointGroupSeed,
) (*CheckpointGroup, error) {
	if seed != nil {
		return nil, fmt.Errorf(
			"%w: seeded activation is not supported for WAL-backed checkpoint groups",
			ErrCheckpointGroupSequence,
		)
	}
	adoptExisting := options.WALBackedAdoptExisting
	var ordered []checkpointGroupMember
	var err error
	if adoptExisting {
		ordered, err = checkpointGroupMembersForWALBackedAdopt(members)
	} else {
		ordered, err = checkpointGroupMembersForMode(members, true)
	}
	if err != nil {
		return nil, err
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

	order := make([]*Table, len(ordered))
	for i := range ordered {
		order[i] = ordered[i].collection
	}
	sortTableSnapshotOrder(order)
	for _, collection := range order {
		collection.writer.Lock()
	}
	defer func() {
		for i := len(order) - 1; i >= 0; i-- {
			order[i].writer.Unlock()
		}
	}()
	for _, collection := range order {
		if collection.closed || collection.checkpointGroup.Load() != nil ||
			collection.checkpointGroupRetired.Load() || collection.onlineCompactionFlight.Load() {
			return nil, ErrCheckpointGroupOwned
		}
	}
	if err := claimCheckpointGroupCatalogLocked(log, ordered); err != nil {
		return nil, err
	}
	if checkpointGroupAfterDirectoryMembershipHook != nil {
		checkpointGroupAfterDirectoryMembershipHook()
	}

	if err := rejectCheckpointGroupCertificate(log.root); err != nil {
		terminalFenceCheckpointGroupActivationLocked(log, order, err)
		return nil, err
	}
	for i := range ordered {
		member := &ordered[i]
		if adoptExisting {
			if !walBackedAdoptableMember(member.collection) {
				return nil, fmt.Errorf(
					"%w: member %q is not adoptable into WAL-backed checkpoint group",
					ErrDatabaseTransactionUnsupportedLane, member.name,
				)
			}
		} else if !walBackedCheckpointLaneSupported(member.collection) {
			return nil, fmt.Errorf(
				"%w: member %q is not a journal-less buffered table",
				ErrDatabaseTransactionUnsupportedLane, member.name,
			)
		}
		if member.collection.Len() != 0 && (!adoptExisting || member.collection != options.BootstrapTable) {
			return nil, fmt.Errorf(
				"%w: missing root vector beside non-empty member %q",
				ErrCheckpointGroupCorrupt, member.name,
			)
		}
	}

	groupID := options.WALBackedGroupID
	if groupID == ([sha256.Size]byte{}) {
		if _, err := rand.Read(groupID[:]); err != nil {
			return nil, fmt.Errorf("vibedb: mint WAL-backed group identity: %w", err)
		}
	}
	lineage := options.WALBackedLineage
	if lineage == ([sha256.Size]byte{}) {
		if _, err := rand.Read(lineage[:]); err != nil {
			return nil, fmt.Errorf("vibedb: mint WAL-backed lineage: %w", err)
		}
	}

	rvPath := filepath.Join(log.dir, ExactRootVectorFilename)
	rv, err := OpenExactRootVectorCheckpoint(rvPath, len(ordered))
	if err != nil {
		return nil, err
	}
	initialVector, err := buildWALBackedRootVectorLocked(
		ordered, 1, walBackedCut(groupID, lineage, 0),
	)
	if err != nil {
		return nil, errors.Join(err, rv.Close())
	}
	if err := rv.Publish(initialVector); err != nil {
		terminalFenceCheckpointGroupActivationLocked(log, order, err)
		return nil, errors.Join(err, rv.Close())
	}
	// Publish succeeded and is durable on disk. Only now is it crash-safe to
	// detach and reclaim legacy .rjournal sidecars and the unused txn.vtm
	// marker: a crash before Publish leaves every legacy file intact, while a
	// crash after Publish reopens authoritatively from checkpoint.roots.
	if adoptExisting {
		if log.marker != nil {
			if err := log.marker.Close(); err != nil {
				terminalFenceCheckpointGroupActivationLocked(log, order, err)
				return nil, errors.Join(err, rv.Close())
			}
			log.marker = nil
			if err := log.root.Remove(txnMarkerFilename); err != nil && !errors.Is(err, os.ErrNotExist) {
				terminalFenceCheckpointGroupActivationLocked(log, order, err)
				return nil, errors.Join(err, rv.Close())
			}
		}
		for i := range ordered {
			if err := adoptTableForWALBackedLocked(ordered[i].collection); err != nil {
				terminalFenceCheckpointGroupActivationLocked(log, order, err)
				return nil, errors.Join(err, rv.Close())
			}
		}
	}
	selected, floors, err := rv.Read()
	if err != nil {
		terminalFenceCheckpointGroupActivationLocked(log, order, err)
		return nil, errors.Join(err, rv.Close())
	}
	if err := installWALBackedMemberFloors(ordered, floors); err != nil {
		terminalFenceCheckpointGroupActivationLocked(log, order, err)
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
	}
	group.rebuildNameIndex()
	for _, collection := range order {
		collection.checkpointGroup.Store(group)
	}
	log.checkpointGroup = group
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
	options.WALBacked = true
	return openTablesWithWALBackedCheckpointGroup(dir, txnOptions, requests, names, options)
}

func openTablesWithWALBackedCheckpointGroup(
	dir string,
	txnOptions TxnLogOptions,
	requests []TransactionTableOpen,
	names []string,
	options CheckpointGroupOptions,
) ([]*Table, *TxnLog, *CheckpointGroup, error) {
	return openTablesWithWALBackedCheckpointGroupWithMembership(
		dir, txnOptions, requests, names, options, nil,
	)
}

func openTablesWithWALBackedCheckpointGroupWithMembership(
	dir string,
	txnOptions TxnLogOptions,
	requests []TransactionTableOpen,
	names []string,
	options CheckpointGroupOptions,
	membershipAuthority *checkpointMembershipRecoveryAuthority,
) ([]*Table, *TxnLog, *CheckpointGroup, error) {
	if len(requests) != len(names) || len(requests) == 0 ||
		len(requests) > storeio.RootVectorMaxMembers {
		return nil, nil, nil, fmt.Errorf(
			"%w: checkpoint request/name membership", ErrTxnTable,
		)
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

	if _, statErr := log.root.Lstat(ExactRootVectorFilename); errors.Is(statErr, os.ErrNotExist) {
		return nil, nil, nil, errors.Join(ErrCheckpointGroupMissing, log.Close())
	} else if statErr != nil {
		return nil, nil, nil, errors.Join(statErr, log.Close())
	}
	adoptExisting := options.WALBackedAdoptExisting
	if _, statErr := log.root.Lstat(checkpointGroupFilename); statErr == nil {
		return nil, nil, nil, errors.Join(
			fmt.Errorf("%w: conflicting legacy sidecar %q beside %s", ErrCheckpointGroupCorrupt, checkpointGroupFilename, ExactRootVectorFilename),
			log.Close(),
		)
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return nil, nil, nil, errors.Join(statErr, log.Close())
	}
	if _, statErr := log.root.Lstat(txnMarkerFilename); statErr == nil {
		if !adoptExisting {
			return nil, nil, nil, errors.Join(
				fmt.Errorf("%w: conflicting legacy sidecar %q beside %s", ErrCheckpointGroupCorrupt, txnMarkerFilename, ExactRootVectorFilename),
				log.Close(),
			)
		}
		// A crash right after initial checkpoint.roots Publish and before
		// txn.vtm removal may leave an unused freshly-minted marker. Only an
		// empty marker (NextSequence == 1) may be removed here.
		marker, _, markerErr := storeio.OpenTxnMarker(
			filepath.Join(log.dir, txnMarkerFilename),
			storeio.TxnMarkerOptions{},
		)
		if markerErr != nil {
			return nil, nil, nil, errors.Join(
				fmt.Errorf("%w: inspect leftover %s: %v", ErrCheckpointGroupCorrupt, txnMarkerFilename, markerErr),
				log.Close(),
			)
		}
		nextSeq := marker.NextSequence()
		closeErr := marker.Close()
		if closeErr != nil || nextSeq != 1 {
			return nil, nil, nil, errors.Join(
				fmt.Errorf("%w: non-empty legacy sidecar %q beside %s", ErrCheckpointGroupCorrupt, txnMarkerFilename, ExactRootVectorFilename),
				closeErr, log.Close(),
			)
		}
		if rmErr := log.root.Remove(txnMarkerFilename); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
			return nil, nil, nil, errors.Join(rmErr, log.Close())
		}
		if syncErr := syncTxnLogDirectory(log.root); syncErr != nil {
			return nil, nil, nil, errors.Join(syncErr, log.Close())
		}
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return nil, nil, nil, errors.Join(statErr, log.Close())
	}

	rvPath := filepath.Join(log.dir, ExactRootVectorFilename)
	expectedMembers := len(requests)
	if membershipAuthority != nil {
		// During a membership transition, checkpoint.roots may still describe
		// the source membership with a different member count than requests.
		expectedMembers = 0
	}
	rv, err := OpenExactRootVectorCheckpoint(rvPath, expectedMembers)
	if err != nil {
		return nil, nil, nil, errors.Join(err, log.Close())
	}
	vector, floors, err := rv.Read()
	if err != nil {
		return nil, nil, nil, errors.Join(err, rv.Close(), log.Close())
	}
	if options.WALBackedGroupID != ([sha256.Size]byte{}) && options.WALBackedGroupID != vector.Cut.GroupID {
		return nil, nil, nil, errors.Join(
			fmt.Errorf("%w: WAL-backed group ID mismatch", storeio.ErrRootVectorIdentity),
			rv.Close(), log.Close(),
		)
	}
	if options.WALBackedLineage != ([sha256.Size]byte{}) && options.WALBackedLineage != vector.Cut.Lineage {
		return nil, nil, nil, errors.Join(
			fmt.Errorf("%w: WAL-backed lineage mismatch", storeio.ErrRootVectorIdentity),
			rv.Close(), log.Close(),
		)
	}
	if !adoptExisting {
		if membershipAuthority != nil {
			return nil, nil, nil, errors.Join(ErrCheckpointMembershipTransition, rv.Close(), log.Close())
		}
		for i := range requests {
			if requests[i].Options.Durability != DurabilityBufferedVisible ||
				requests[i].Options.RecoveryJournal ||
				requests[i].Options.SealedRecoveryJournalBytes != 0 {
				return nil, nil, nil, errors.Join(
					fmt.Errorf("%w: member %q requires journal-less buffered durability", ErrDatabaseTransactionUnsupportedLane, names[i]),
					rv.Close(), log.Close(),
				)
			}
		}
	}

	var membershipRecord checkpointMembershipCertificate
	transitioningMembership := false
	sourceCert := walBackedCertFromRootVector(vector)
	if membershipAuthority != nil {
		if membershipAuthority.authorization == ([sha256.Size]byte{}) {
			return nil, nil, nil, errors.Join(ErrCheckpointMembershipTransition, rv.Close(), log.Close())
		}
		membershipRecord, err = openCheckpointMembershipCertificate(log)
		if err != nil || checkpointMembershipWitness(membershipRecord) != membershipAuthority.witness ||
			membershipRecord.authorization != membershipAuthority.authorization {
			return nil, nil, nil, errors.Join(ErrCheckpointMembershipTransition, err, rv.Close(), log.Close())
		}
		if membershipRecord.source == checkpointMembershipSourceDigest(sourceCert) {
			transitioningMembership = true
		}
	}
	if err := settleCheckpointMemberIntents(log, vector.Members); err != nil {
		return nil, nil, nil, errors.Join(err, rv.Close(), log.Close())
	}
	if !transitioningMembership && (len(vector.Members) != len(requests) || len(floors) != len(requests)) {
		return nil, nil, nil, errors.Join(
			fmt.Errorf("%w: root vector member count mismatch", ErrCheckpointGroupCorrupt),
			rv.Close(), log.Close(),
		)
	}

	type memberTarget struct {
		member     RootVectorMember
		floor      uint64
		maxFileEnd uint64
	}
	targetsByDigest := make(map[[sha256.Size]byte]memberTarget, len(vector.Members))
	for i, member := range vector.Members {
		floorGen := uint64(0)
		maxFileEnd := uint64(0)
		for _, floor := range floors {
			if floor.NameDigest == member.NameDigest && floor.StoreID == member.StoreID {
				floorGen = floor.Generation
				maxFileEnd = floor.MaxFileEnd
				break
			}
		}
		if floorGen == 0 {
			return nil, nil, nil, errors.Join(
				fmt.Errorf("%w: missing floor for member %d", ErrCheckpointGroupCorrupt, i),
				rv.Close(), log.Close(),
			)
		}
		targetsByDigest[member.NameDigest] = memberTarget{
			member:     member,
			floor:      floorGen,
			maxFileEnd: maxFileEnd,
		}
	}
	var recordMembersByDigest map[[sha256.Size]byte]checkpointMembershipMember
	if transitioningMembership {
		recordMembersByDigest = make(map[[sha256.Size]byte]checkpointMembershipMember, len(membershipRecord.members))
		for _, recMember := range membershipRecord.members {
			recordMembersByDigest[recMember.nameDigest] = recMember
		}
	}

	abort := func(collections []*Table, cause error) (
		[]*Table, *TxnLog, *CheckpointGroup, error,
	) {
		cleanup := rv.Close()
		for i := len(collections) - 1; i >= 0; i-- {
			if collections[i] != nil {
				cleanup = errors.Join(cleanup, collections[i].closeResources())
			}
		}
		cleanup = errors.Join(cleanup, log.Close())
		return nil, nil, nil, errors.Join(cause, cleanup)
	}

	collections := make([]*Table, len(requests))
	freshTarget := make([]bool, len(requests))
	var seenNames bytemap.Set
	seenNames.Reserve(len(requests))
	seenStores := make(map[[16]byte]int, len(requests))
	for i := range requests {
		if names[i] == "" {
			return abort(collections[:i], ErrTableName)
		}
		if !seenNames.AddString(names[i]) {
			return abort(collections[:i], fmt.Errorf("%w: duplicate member %q", ErrTxnTable, names[i]))
		}
		digest := sha256.Sum256([]byte(names[i]))
		target, inSource := targetsByDigest[digest]
		isKeptMember := inSource
		if transitioningMembership {
			recMember, inRecord := recordMembersByDigest[digest]
			if !inRecord {
				return abort(collections[:i], ErrCheckpointMembershipTransition)
			}
			isKeptMember = inSource && target.member.StoreID == recMember.storeID
		} else if !inSource {
			return abort(collections[:i], fmt.Errorf("%w: member %q not in root vector", ErrCheckpointGroupCorrupt, names[i]))
		}

		var collection *Table
		var openErr error
		if isKeptMember {
			rootCopy := target.member.Root
			openOpts := requests[i].Options
			sealedBytes := openOpts.SealedRecoveryJournalBytes
			if adoptExisting {
				openOpts.Durability = DurabilityBufferedVisible
				openOpts.RecoveryJournal = false
				openOpts.SealedRecoveryJournalBytes = 0
				openOpts.PortableSealedCapacity = false
			}
			collection, openErr = openTable(
				requests[i].File, openOpts,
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
				return abort(collections[:i], openErr)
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
							return abort(append(collections[:i], collection), truncErr)
						}
					}
				}
			}
		} else {
			// Fresh target member added by a finalized membership transition.
			collection, openErr = openTable(
				requests[i].File, requests[i].Options,
				collectionOpenConfig{
					checkpointGroupRecovery: true,
				},
			)
			if openErr != nil {
				return abort(collections[:i], openErr)
			}
			if collection.Generation() == 0 ||
				collection.Generation() != collection.DurableGeneration() ||
				(collection.journal != nil && collection.journal.Cursor() != 0) ||
				!walBackedAdoptableMember(collection) {
				return abort(append(collections[:i], collection), ErrCheckpointMembershipTransition)
			}
			freshTarget[i] = true
		}
		collections[i] = collection
		if previous, dup := seenStores[collection.storeID]; dup {
			return abort(collections[:i+1], fmt.Errorf(
				"%w: requests %d and %d have duplicate StoreID %x",
				ErrTxnTable, previous, i, collection.storeID,
			))
		}
		seenStores[collection.storeID] = i
	}

	named := make([]NamedTable, len(collections))
	for i := range collections {
		named[i] = NamedTable{Name: names[i], Table: collections[i]}
	}
	var members []checkpointGroupMember
	if adoptExisting {
		members, err = checkpointGroupMembersForWALBackedAdopt(named)
	} else {
		members, err = checkpointGroupMembersForMode(named, true)
	}
	if err != nil {
		return abort(collections, err)
	}
	if err := validateCheckpointGroupDirectoryMembership(log, members); err != nil {
		return abort(collections, fmt.Errorf("validate checkpoint directory membership: %w", err))
	}
	if transitioningMembership {
		targetMembers, targetErr := checkpointMembershipMembersFromTables(members)
		if targetErr != nil || membershipRecord.target != checkpointMembershipTargetDigest(targetMembers) ||
			!slices.EqualFunc(membershipRecord.members, targetMembers, func(a, b checkpointMembershipMember) bool {
				return a == b
			}) {
			return abort(collections, errors.Join(ErrCheckpointMembershipTransition, targetErr))
		}
		if err := syncCheckpointMembershipCertificate(log, membershipRecord); err != nil {
			return abort(collections, err)
		}
		if vector.Sequence > math.MaxUint64-2 {
			return abort(collections, ErrCheckpointGroupSequence)
		}
		order := make([]*Table, len(members))
		for i := range members {
			order[i] = members[i].collection
		}
		sortTableSnapshotOrder(order)
		for _, c := range order {
			c.writer.Lock()
		}
		nextVector, vecErr := buildWALBackedRootVectorLocked(
			members, vector.Sequence+1,
			walBackedCut(vector.Cut.GroupID, vector.Cut.Lineage, vector.Cut.Applied),
		)
		for i := len(order) - 1; i >= 0; i-- {
			order[i].writer.Unlock()
		}
		if vecErr != nil {
			return abort(collections, vecErr)
		}
		newRV, replaceErr := replaceExactRootVectorAtomic(log, rv, rvPath, nextVector)
		if replaceErr != nil {
			rv = nil
			return abort(collections, replaceErr)
		}
		rv = newRV
		vector, floors, err = rv.Read()
		if err != nil {
			return abort(collections, err)
		}
		// checkpoint.roots now authoritatively selects the target membership.
		// Adopt any newly added target members (detaching/truncating .rjournal).
		for i, isFresh := range freshTarget {
			if !isFresh {
				continue
			}
			c := collections[i]
			c.writer.Lock()
			adoptErr := adoptTableForWALBackedLocked(c)
			c.writer.Unlock()
			if adoptErr != nil {
				return abort(collections, adoptErr)
			}
		}
		if err := installWALBackedMemberFloors(members, floors); err != nil {
			return abort(collections, err)
		}
	} else if membershipAuthority != nil {
		if err := validateSelectedCheckpointMembership(log, sourceCert, members, *membershipAuthority); err != nil {
			return abort(collections, err)
		}
	}
	for _, collection := range collections {
		log.registerTable(collection)
	}

	group := &CheckpointGroup{
		log:                  log,
		members:              members,
		namedMembers:         checkpointNamedMembers(members),
		opts:                 options,
		walBacked:            true,
		rootVectorCheckpoint: rv,
		walGroupID:           vector.Cut.GroupID,
		walLineage:           vector.Cut.Lineage,
		rootVectorSequence:   vector.Sequence,
		applied:              vector.Cut.Applied,
		txn:                  vector.Cut.Applied,
	}
	group.rebuildNameIndex()
	group.certApplied.Store(vector.Cut.Applied)
	group.certTxn.Store(vector.Cut.Applied)
	group.foldedTxn.Store(vector.Cut.Applied)
	group.visibleApplied.Store(vector.Cut.Applied)
	group.visibleTxn.Store(vector.Cut.Applied)

	log.commitMu.Lock()
	if err := group.attachWALBackedLocked(); err != nil {
		log.commitMu.Unlock()
		return abort(collections, err)
	}
	log.commitMu.Unlock()
	// A crash during an online index build can leave a member root naming
	// its staging region; nothing durable references it, so release it.
	for _, member := range members {
		if err := member.collection.releaseStagingRegionAtOpen(indexDDLOwner{group: group}); err != nil {
			return abort(collections, err)
		}
	}
	return collections, log, group, nil
}

func (g *CheckpointGroup) attachWALBackedLocked() error {
	if g == nil || g.log == nil || !g.walBacked ||
		g.log.checkpointGroup != nil || g.log.checkpointGroupRetired {
		return ErrCheckpointGroupOwned
	}
	order := make([]*Table, len(g.members))
	for i := range g.members {
		order[i] = g.members[i].collection
	}
	sortTableSnapshotOrder(order)
	for _, c := range order {
		c.writer.Lock()
	}
	defer func() {
		for i := len(order) - 1; i >= 0; i-- {
			order[i].writer.Unlock()
		}
	}()
	for _, c := range order {
		if c.closed || c.checkpointGroup.Load() != nil || c.checkpointGroupRetired.Load() ||
			c.onlineCompactionFlight.Load() {
			return ErrCheckpointGroupOwned
		}
	}
	for _, c := range order {
		c.checkpointGroup.Store(g)
	}
	g.log.checkpointGroup = g
	return nil
}

func replaceExactRootVectorAtomic(
	log *TxnLog,
	current *ExactRootVectorCheckpoint,
	rvPath string,
	vector RootVector,
) (*ExactRootVectorCheckpoint, error) {
	tmpPath := filepath.Join(log.dir, walBackedMembershipTempFilename)
	tmpRV, err := openExactRootVectorCheckpoint(tmpPath, len(vector.Members), true)
	if errors.Is(err, os.ErrExist) {
		if removeErr := log.root.Remove(walBackedMembershipTempFilename); removeErr != nil && !errors.Is(removeErr, os.ErrNotExist) {
			return nil, errors.Join(removeErr, current.Close())
		}
		tmpRV, err = openExactRootVectorCheckpoint(tmpPath, len(vector.Members), true)
	}
	if err != nil {
		return nil, errors.Join(err, current.Close())
	}
	if err := tmpRV.publish(vector, vector.Sequence, true); err != nil {
		return nil, errors.Join(err, tmpRV.Close(), log.root.Remove(walBackedMembershipTempFilename), current.Close())
	}
	// On Unix the open descriptor and its writer lease follow the rename.
	// Keep both until publication so another opener cannot claim the new file.
	if runtime.GOOS == "windows" {
		if err := tmpRV.Close(); err != nil {
			return nil, errors.Join(err, log.root.Remove(walBackedMembershipTempFilename), current.Close())
		}
	}
	if err := current.Close(); err != nil {
		return nil, errors.Join(err, tmpRV.Close(), log.root.Remove(walBackedMembershipTempFilename))
	}
	if err := log.root.Rename(walBackedMembershipTempFilename, ExactRootVectorFilename); err != nil {
		return nil, errors.Join(err, tmpRV.Close(), log.root.Remove(walBackedMembershipTempFilename))
	}
	if err := syncTxnLogDirectory(log.root); err != nil {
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
