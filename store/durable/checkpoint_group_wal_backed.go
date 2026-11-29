package durable

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"github.com/thesyncim/vibedb/internal/storeio"
)

const defaultWALBackedCheckpointEvery uint64 = 4096

var (
	walBackedCutDomain = []byte("vibedb/checkpoint-group/wal-backed-cut/v1\x00")
	// walBackedCheckpointAfterMemberFlushHook is a test-only fault hook invoked
	// after each member finishes flushing during checkpointWALBackedLocked,
	// before checkpoint.roots is published.
	walBackedCheckpointAfterMemberFlushHook func(memberName string) error
)

// IsWALBacked reports whether the checkpoint group operates in exact-root-vector
// WAL-backed mode (no per-member .rjournal sidecars, no txn.vtm marker, and
// checkpoint.roots as the atomic multi-collection durability authority).
func (g *CheckpointGroup) IsWALBacked() bool {
	return g != nil && g.walBacked
}

// HasWALBackedCheckpointGroup reports whether this collection is exclusively
// owned by a WAL-backed CheckpointGroup.
func (c *Collection) HasWALBackedCheckpointGroup() bool {
	if c == nil {
		return false
	}
	group := c.checkpointGroup.Load()
	return group != nil && group.walBacked
}

func (c *Collection) walBackedCheckpointGroup() bool {
	if c == nil {
		return false
	}
	group := c.checkpointGroup.Load()
	return group != nil && group.walBacked
}

func walBackedCheckpointLaneSupported(c *Collection) bool {
	return c != nil && c.buffered() && !c.options.RecoveryJournal &&
		!c.journalEnabled() && c.journalID == ([16]byte{}) &&
		c.options.SealedRecoveryJournalBytes == 0
}

func walBackedCut(groupID, lineage [sha256.Size]byte, applied uint64) RootVectorCut {
	if applied == 0 {
		return RootVectorCut{
			Lineage: lineage,
			GroupID: groupID,
		}
	}
	h := sha256.New()
	_, _ = h.Write(walBackedCutDomain)
	_, _ = h.Write(groupID[:])
	_, _ = h.Write(lineage[:])
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], applied)
	_, _ = h.Write(buf[:])
	var digest [sha256.Size]byte
	h.Sum(digest[:0])
	return RootVectorCut{
		Applied:     applied,
		Term:        1,
		EntryDigest: digest,
		Lineage:     lineage,
		GroupID:     groupID,
	}
}

func compareWALBackedVectorMembers(left, right RootVectorMember) int {
	if cmp := bytes.Compare(left.NameDigest[:], right.NameDigest[:]); cmp != 0 {
		return cmp
	}
	if cmp := bytes.Compare(left.StoreID[:], right.StoreID[:]); cmp != 0 {
		return cmp
	}
	return bytes.Compare(left.JournalID[:], right.JournalID[:])
}

func buildWALBackedRootVectorLocked(
	members []checkpointGroupMember,
	sequence uint64,
	cut RootVectorCut,
) (RootVector, error) {
	vectorMembers := make([]RootVectorMember, len(members))
	for i, member := range members {
		image, err := exactRootImageLocked(member.collection)
		if err != nil {
			return RootVector{}, err
		}
		vectorMembers[i] = RootVectorMember{
			NameDigest: member.nameDigest,
			StoreID:    member.storeID,
			JournalID:  member.journalID,
			Root:       image,
		}
	}
	slices.SortFunc(vectorMembers, compareWALBackedVectorMembers)
	return RootVector{
		Sequence: sequence,
		Cut:      cut,
		Members:  vectorMembers,
	}, nil
}

func installWALBackedMemberFloors(
	members []checkpointGroupMember,
	floors []RootVectorMemberFloor,
) error {
	if len(floors) != len(members) {
		return fmt.Errorf("%w: floor count mismatch", storeio.ErrRootVectorMember)
	}
	for _, member := range members {
		matched := false
		for _, floor := range floors {
			if floor.NameDigest == member.nameDigest && floor.StoreID == member.storeID {
				if err := member.collection.installExactRootRecoveryFloor(floor.Generation); err != nil {
					return err
				}
				matched = true
				break
			}
		}
		if !matched {
			return fmt.Errorf("%w: missing floor for member %q", storeio.ErrRootVectorMember, member.name)
		}
	}
	return nil
}

func newWALBackedCheckpointGroup(
	log *TxnLog,
	members []NamedCollection,
	options CheckpointGroupOptions,
	seed *CheckpointGroupSeed,
) (*CheckpointGroup, error) {
	if seed != nil {
		return nil, fmt.Errorf(
			"%w: seeded activation is not supported for WAL-backed checkpoint groups",
			ErrCheckpointGroupSequence,
		)
	}
	ordered, err := checkpointGroupMembersForMode(members, true)
	if err != nil {
		return nil, err
	}
	if log == nil {
		return nil, fmt.Errorf("%w: nil transaction log", ErrCheckpointGroupOwned)
	}
	if err := log.validateCollectionsForMode(members, true); err != nil {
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
	if err := log.validateCollectionsForModeLocked(members, true); err != nil {
		return nil, err
	}
	if log.marker != nil {
		return nil, fmt.Errorf("%w: WAL-backed checkpoint group cannot share a minted transaction marker", ErrCheckpointGroupCorrupt)
	}

	order := make([]*Collection, len(ordered))
	for i := range ordered {
		order[i] = ordered[i].collection
	}
	sortCollectionSnapshotOrder(order)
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
	for _, member := range ordered {
		if !walBackedCheckpointLaneSupported(member.collection) {
			return nil, fmt.Errorf(
				"%w: member %q is not a journal-less buffered collection",
				ErrDatabaseTransactionUnsupportedLane, member.name,
			)
		}
		if member.collection.Len() != 0 {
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
	selected, floors, err := rv.Read()
	if err != nil {
		terminalFenceCheckpointGroupActivationLocked(log, order, err)
		return nil, errors.Join(err, rv.Close())
	}
	if err := installWALBackedMemberFloors(ordered, floors); err != nil {
		terminalFenceCheckpointGroupActivationLocked(log, order, err)
		return nil, errors.Join(err, rv.Close())
	}

	byName := make(map[string]*Collection, len(ordered))
	for _, member := range ordered {
		byName[member.name] = member.collection
	}
	group := &CheckpointGroup{
		log:                  log,
		members:              ordered,
		namedMembers:         checkpointNamedMembers(ordered),
		byName:               byName,
		opts:                 options,
		walBacked:            true,
		rootVectorCheckpoint: rv,
		walGroupID:           groupID,
		walLineage:           lineage,
		rootVectorSequence:   selected.Sequence,
	}
	for _, collection := range order {
		collection.checkpointGroup.Store(group)
	}
	log.checkpointGroup = group
	return group, nil
}

// OpenCollectionsWithWALBackedCheckpointGroup reopens a fixed collection set
// owned by a WAL-backed exact-root-vector CheckpointGroup. Every member is
// repaired to the exact durable InlineSuperblock recorded in checkpoint.roots
// so crash recovery before a physical checkpoint cleanly returns to the last
// durable CheckpointAppliedIndex for deterministic Raft WAL replay.
func OpenCollectionsWithWALBackedCheckpointGroup(
	dir string,
	txnOptions TxnLogOptions,
	requests []TransactionCollectionOpen,
	names []string,
	options CheckpointGroupOptions,
) ([]*Collection, *TxnLog, *CheckpointGroup, error) {
	options.WALBacked = true
	return openCollectionsWithWALBackedCheckpointGroup(dir, txnOptions, requests, names, options)
}

func openCollectionsWithWALBackedCheckpointGroup(
	dir string,
	txnOptions TxnLogOptions,
	requests []TransactionCollectionOpen,
	names []string,
	options CheckpointGroupOptions,
) ([]*Collection, *TxnLog, *CheckpointGroup, error) {
	if len(requests) != len(names) || len(requests) == 0 ||
		len(requests) > checkpointGroupMaxMembers {
		return nil, nil, nil, fmt.Errorf(
			"%w: checkpoint request/name membership", ErrTxnCollection,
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
	if err := validateTransactionCollectionRequests(log.rootInfo, requests); err != nil {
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
	for _, forbidden := range []string{checkpointGroupFilename, txnMarkerFilename} {
		if _, statErr := log.root.Lstat(forbidden); statErr == nil {
			return nil, nil, nil, errors.Join(
				fmt.Errorf("%w: conflicting legacy sidecar %q beside %s", ErrCheckpointGroupCorrupt, forbidden, ExactRootVectorFilename),
				log.Close(),
			)
		} else if !errors.Is(statErr, os.ErrNotExist) {
			return nil, nil, nil, errors.Join(statErr, log.Close())
		}
	}

	rvPath := filepath.Join(log.dir, ExactRootVectorFilename)
	rv, err := OpenExactRootVectorCheckpoint(rvPath, len(requests))
	if err != nil {
		return nil, nil, nil, errors.Join(err, log.Close())
	}
	vector, floors, err := rv.Read()
	if err != nil {
		return nil, nil, nil, errors.Join(err, rv.Close(), log.Close())
	}
	if len(vector.Members) != len(requests) || len(floors) != len(requests) {
		return nil, nil, nil, errors.Join(
			fmt.Errorf("%w: root vector member count mismatch", ErrCheckpointGroupCorrupt),
			rv.Close(), log.Close(),
		)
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

	type memberTarget struct {
		member RootVectorMember
		floor  uint64
	}
	targetsByDigest := make(map[[sha256.Size]byte]memberTarget, len(vector.Members))
	for i, member := range vector.Members {
		floorGen := uint64(0)
		for _, floor := range floors {
			if floor.NameDigest == member.NameDigest && floor.StoreID == member.StoreID {
				floorGen = floor.Generation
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
			member: member,
			floor:  floorGen,
		}
	}

	abort := func(collections []*Collection, cause error) (
		[]*Collection, *TxnLog, *CheckpointGroup, error,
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

	collections := make([]*Collection, len(requests))
	seenNames := make(map[string]struct{}, len(requests))
	seenStores := make(map[[16]byte]int, len(requests))
	for i := range requests {
		if names[i] == "" {
			return abort(collections[:i], ErrCollectionName)
		}
		if _, dup := seenNames[names[i]]; dup {
			return abort(collections[:i], fmt.Errorf("%w: duplicate member %q", ErrTxnCollection, names[i]))
		}
		seenNames[names[i]] = struct{}{}
		digest := sha256.Sum256([]byte(names[i]))
		target, ok := targetsByDigest[digest]
		if !ok {
			return abort(collections[:i], fmt.Errorf("%w: member %q not in root vector", ErrCheckpointGroupCorrupt, names[i]))
		}
		rootCopy := target.member.Root
		collection, openErr := openCollection(
			requests[i].File, requests[i].Options,
			collectionOpenConfig{
				checkpointGroupRecovery: true,
				exactRoot:               &rootCopy,
				exactRootStoreID:        target.member.StoreID,
				exactRecoveryFloor:      target.floor,
			},
		)
		if openErr != nil {
			return abort(collections[:i], openErr)
		}
		collections[i] = collection
		if previous, dup := seenStores[collection.storeID]; dup {
			return abort(collections[:i+1], fmt.Errorf(
				"%w: requests %d and %d have duplicate StoreID %x",
				ErrTxnCollection, previous, i, collection.storeID,
			))
		}
		seenStores[collection.storeID] = i
	}

	named := make([]NamedCollection, len(collections))
	for i := range collections {
		named[i] = NamedCollection{Name: names[i], Collection: collections[i]}
	}
	members, err := checkpointGroupMembersForMode(named, true)
	if err != nil {
		return abort(collections, err)
	}
	if err := validateCheckpointGroupDirectoryMembership(log, members); err != nil {
		return abort(collections, fmt.Errorf("validate checkpoint directory membership: %w", err))
	}
	for _, collection := range collections {
		log.registerCollection(collection)
	}

	byName := make(map[string]*Collection, len(members))
	for _, member := range members {
		byName[member.name] = member.collection
	}
	group := &CheckpointGroup{
		log:                  log,
		members:              members,
		namedMembers:         checkpointNamedMembers(members),
		byName:               byName,
		opts:                 options,
		walBacked:            true,
		rootVectorCheckpoint: rv,
		walGroupID:           vector.Cut.GroupID,
		walLineage:           vector.Cut.Lineage,
		rootVectorSequence:   vector.Sequence,
		applied:              vector.Cut.Applied,
		txn:                  vector.Cut.Applied,
		foldedTxn:            vector.Cut.Applied,
	}
	group.certApplied.Store(vector.Cut.Applied)
	group.certTxn.Store(vector.Cut.Applied)
	group.visibleApplied.Store(vector.Cut.Applied)
	group.visibleTxn.Store(vector.Cut.Applied)

	log.commitMu.Lock()
	if err := group.attachWALBackedLocked(); err != nil {
		log.commitMu.Unlock()
		return abort(collections, err)
	}
	log.commitMu.Unlock()
	return collections, log, group, nil
}

func (g *CheckpointGroup) attachWALBackedLocked() error {
	if g == nil || g.log == nil || !g.walBacked ||
		g.log.checkpointGroup != nil || g.log.checkpointGroupRetired {
		return ErrCheckpointGroupOwned
	}
	order := make([]*Collection, len(g.members))
	for i := range g.members {
		order[i] = g.members[i].collection
	}
	sortCollectionSnapshotOrder(order)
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

func (g *CheckpointGroup) updateWALBackedLocked(
	update checkpointGroupUpdate,
	members []NamedCollection,
	limits TxnLimits,
	fn func(*DatabaseBatch) error,
) error {
	if update.consecutive {
		if g.applied == math.MaxUint64 || update.firstApplied != g.applied+1 ||
			update.lastApplied < update.firstApplied ||
			update.lastApplied == math.MaxUint64 ||
			update.lastApplied-update.firstApplied >= MaxCheckpointGroupUpdateEntries {
			return fmt.Errorf(
				"%w: have %d, consecutive range [%d,%d]",
				ErrCheckpointGroupSequence, g.applied,
				update.firstApplied, update.lastApplied,
			)
		}
	} else if update.lastApplied < g.applied ||
		update.lastApplied > g.applied+1 || update.lastApplied == math.MaxUint64 {
		return fmt.Errorf(
			"%w: have %d, transition %d",
			ErrCheckpointGroupSequence, g.applied, update.lastApplied,
		)
	}
	batch, err := g.batch.prepare(members)
	if err != nil {
		return err
	}
	if batch == nil {
		return fmt.Errorf("%w: transition has no durable mutation", ErrCheckpointGroupSequence)
	}
	defer g.batch.release()
	for _, member := range members {
		if owned := g.byName[member.Name]; owned == nil || owned != member.Collection {
			return fmt.Errorf(
				"%w: member %q is outside the fixed group",
				ErrCheckpointGroupOwned, member.Name,
			)
		}
	}
	if g.txn >= math.MaxUint64-1 || g.rootVectorSequence > math.MaxUint64-2 {
		return ErrCheckpointGroupSequence
	}

	checkpointDue := g.txn-g.certTxn.Load() >= g.opts.CheckpointEvery
	if checkpointDue {
		before := g.physicalCheckpoints.Load()
		if err := g.checkpointWALBackedLocked(); err != nil {
			return err
		}
		if g.physicalCheckpoints.Load() != before {
			g.periodicCheckpoints.Add(1)
		}
	}

	if err := fn(batch); err != nil {
		return err
	}

	dirty := g.batch.dirty[:0]
	totalDocs := 0
	var totalBytes int64
	for _, member := range members {
		wb := batch.byName[member.Name]
		if wb.Len() == 0 {
			continue
		}
		dirty = append(dirty, member)
		totalDocs += wb.Len()
		totalBytes += int64(len(wb.keys) + len(wb.values))
	}
	g.batch.dirty = dirty
	if len(dirty) == 0 {
		return fmt.Errorf("%w: transition has no durable mutation", ErrCheckpointGroupSequence)
	}
	if err := checkTxnLimits(limits, len(dirty), totalDocs, totalBytes); err != nil {
		return err
	}

	pressureRetry := false
	for attempt := 0; attempt < 2; attempt++ {
		err = g.commitTransitionWALBackedLocked(g.txn+1, update.lastApplied, dirty, batch.byName, limits)
		if !errors.Is(err, ErrCheckpointGroupPressure) {
			if err == nil {
				if update.consecutive {
					span := update.lastApplied - update.firstApplied + 1
					if span > 1 && uint8(span) > g.maxApplySpan {
						g.maxApplySpan = uint8(span)
						g.maxSpanTxn = g.txn + 1
						g.maxSpanFirst = update.firstApplied
						g.maxSpanLast = update.lastApplied
					}
				}
				g.txn++
				g.applied = update.lastApplied
				g.updates.Add(1)
			}
			return err
		}
		if pressureRetry {
			return err
		}
		pressureRetry = true
		before := g.physicalCheckpoints.Load()
		if err := g.checkpointWALBackedLocked(); err != nil {
			return err
		}
		if g.physicalCheckpoints.Load() != before {
			g.pressureCheckpoints.Add(1)
		}
	}
	return ErrCheckpointGroupPressure
}

func (g *CheckpointGroup) commitTransitionWALBackedLocked(
	txnID uint64,
	applied uint64,
	dirty []NamedCollection,
	byName map[string]*WriteBatch,
	limits TxnLimits,
) (err error) {
	log := g.log
	log.commitMu.Lock()
	defer log.commitMu.Unlock()
	if log.checkpointGroup != g {
		return ErrCheckpointGroupOwned
	}
	if log.poison != nil {
		return fmt.Errorf("%w: %w", ErrTxnLogPoisoned, log.poison)
	}

	if cap(g.batch.order) < len(dirty) {
		g.batch.order = make([]NamedCollection, len(dirty))
	} else {
		g.batch.order = g.batch.order[:len(dirty)]
	}
	order := g.batch.order
	copy(order, dirty)
	sortNamedCollectionSnapshotOrder(order)
	for i := range order {
		order[i].Collection.writer.Lock()
	}
	defer func() {
		for i := len(order) - 1; i >= 0; i-- {
			order[i].Collection.writer.Unlock()
		}
		clear(order)
		g.batch.order = g.batch.order[:0]
	}()

	for i := range order {
		c := order[i].Collection
		if c.checkpointGroup.Load() != g || c.closed {
			return ErrCheckpointGroupOwned
		}
	}
	if err := canonicalizePrimaryTransactionBatches(dirty, byName, limits); err != nil {
		return err
	}
	if cap(g.batch.staged) < len(order) {
		g.batch.staged = make([]stagedPrimaryBatch, len(order))
	} else {
		g.batch.staged = g.batch.staged[:len(order)]
		clear(g.batch.staged)
	}
	staged := g.batch.staged
	stagedLive := 0
	defer func() {
		if err != nil {
			for i := stagedLive - 1; i >= 0; i-- {
				order[i].Collection.unwindStagedPrimaryBatch(&staged[i])
			}
		}
		clear(staged)
		g.batch.staged = g.batch.staged[:0]
	}()
	for i := range order {
		c := order[i].Collection
		st, stageErr := c.stagePrimaryBatchConditionalLocked(byName[order[i].Name])
		if stageErr != nil {
			return stageErr
		}
		if !st.live {
			return fmt.Errorf("%w: staged empty member %q", ErrTxnCollection, order[i].Name)
		}
		staged[i] = st
		stagedLive = i + 1
	}

	// Publish all dirty members atomically in RAM. Durability is guaranteed by
	// the external Raft WAL up to the next exact-root-vector checkpoint.
	for i := range order {
		order[i].Collection.snapshotGate.Lock()
	}
	for i := range order {
		c := order[i].Collection
		c.batchPrimaryAdmitted = c.batchPrimaryAdmitted[:0]
		c.publishPrimaryBatchGateHeld(staged[i])
		staged[i].live = false
	}
	g.visibleTxn.Store(txnID)
	g.visibleApplied.Store(applied)
	for i := len(order) - 1; i >= 0; i-- {
		order[i].Collection.snapshotGate.Unlock()
	}
	stagedLive = 0
	return nil
}

func (c *Collection) hasPendingWALBackedStateLocked() bool {
	if c == nil || c.closed {
		return false
	}
	if c.primaryUnifiedOverlay != nil && c.primaryUnifiedOverlay.hasPending() {
		return true
	}
	if len(c.primaryPendingParents) != 0 || c.primaryTailSplit != nil || c.packedLogicalCutPending() {
		return true
	}
	state := c.state.Load()
	if state != nil && state != c.durableState.Load() {
		return true
	}
	return state != nil && c.committer != nil && state.root.Generation != c.committer.DurableGeneration()
}

func (g *CheckpointGroup) checkpointWALBackedLocked() error {
	if g.foldedTxn == g.txn && g.certTxn.Load() == g.txn {
		return nil
	}
	if g.rootVectorSequence > math.MaxUint64-2 {
		return ErrCheckpointGroupSequence
	}

	g.walBackedCheckpointing.Store(true)
	defer g.walBackedCheckpointing.Store(false)

	g.log.commitMu.Lock()
	defer g.log.commitMu.Unlock()

	if len(g.members) > 1 && walBackedCheckpointAfterMemberFlushHook == nil {
		errs := make([]error, len(g.members))
		var wg sync.WaitGroup
		for idx, member := range g.members {
			wg.Add(1)
			go func(i int, c *Collection) {
				defer wg.Done()
				c.writer.Lock()
				var err error
				folded := false
				if c.hasPendingWALBackedStateLocked() {
					err = c.checkpointBufferedLocked()
					if err == nil && !c.closed && !c.primaryStructuralActive && c.primaryUnderfilledCount > 0 {
						c.mergeUnderfilledPrimaryLeavesLocked()
					}
					folded = err == nil
				}
				c.writer.Unlock()
				if err != nil {
					errs[i] = err
					return
				}
				if folded {
					g.physicalCheckpoints.Add(1)
				}
			}(idx, member.collection)
		}
		wg.Wait()
		for _, err := range errs {
			if err != nil {
				return g.poisonLocked(err)
			}
		}
	} else {
		for _, member := range g.members {
			c := member.collection
			c.writer.Lock()
			var err error
			folded := false
			if c.hasPendingWALBackedStateLocked() {
				err = c.checkpointBufferedLocked()
				if err == nil && !c.closed && !c.primaryStructuralActive && c.primaryUnderfilledCount > 0 {
					c.mergeUnderfilledPrimaryLeavesLocked()
				}
				folded = err == nil
			}
			c.writer.Unlock()
			if err != nil {
				return g.poisonLocked(err)
			}
			if folded {
				g.physicalCheckpoints.Add(1)
			}
			if walBackedCheckpointAfterMemberFlushHook != nil {
				if hookErr := walBackedCheckpointAfterMemberFlushHook(member.name); hookErr != nil {
					return g.poisonLocked(hookErr)
				}
			}
		}
	}

	// Capture every member's durable root image under writer locks in snapshot order.
	order := make([]*Collection, len(g.members))
	for i := range g.members {
		order[i] = g.members[i].collection
	}
	sortCollectionSnapshotOrder(order)
	for _, c := range order {
		c.writer.Lock()
	}
	vector, err := buildWALBackedRootVectorLocked(
		g.members,
		g.rootVectorSequence+1,
		walBackedCut(g.walGroupID, g.walLineage, g.applied),
	)
	for i := len(order) - 1; i >= 0; i-- {
		order[i].writer.Unlock()
	}
	if err != nil {
		return g.poisonLocked(err)
	}

	if err := g.rootVectorCheckpoint.Publish(vector); err != nil {
		return g.poisonLocked(journalCommitOutcomeUnknown(err))
	}
	selected, floors, err := g.rootVectorCheckpoint.Read()
	if err != nil {
		return g.poisonLocked(journalCommitOutcomeUnknown(err))
	}
	if err := installWALBackedMemberFloors(g.members, floors); err != nil {
		return g.poisonLocked(err)
	}

	g.rootVectorSequence = selected.Sequence
	g.foldedTxn = g.txn
	g.certTxn.Store(g.txn)
	g.certApplied.Store(g.applied)
	g.certificateSyncs.Add(1)
	g.barrierSyncs.Add(1)
	g.checkpoints.Add(1)
	return nil
}

func checkpointGroupMembersForMode(
	members []NamedCollection,
	walBacked bool,
) ([]checkpointGroupMember, error) {
	if len(members) == 0 || len(members) > checkpointGroupMaxMembers {
		return nil, fmt.Errorf("%w: fixed membership size %d", ErrTxnCollection, len(members))
	}
	validated, err := validateTxnMembers(members)
	if err != nil {
		return nil, err
	}
	if len(validated) == 0 || len(validated) > checkpointGroupMaxMembers {
		return nil, fmt.Errorf("%w: fixed membership size %d", ErrTxnCollection, len(validated))
	}
	slices.SortFunc(validated, func(a, b NamedCollection) int {
		return strings.Compare(a.Name, b.Name)
	})
	result := make([]checkpointGroupMember, len(validated))
	for i := range validated {
		c := validated[i].Collection
		if walBacked {
			if !walBackedCheckpointLaneSupported(c) {
				return nil, fmt.Errorf("%w: member %q is not a journal-less buffered collection", ErrDatabaseTransactionUnsupportedLane, validated[i].Name)
			}
		} else {
			if !databaseTxnLaneSupported(c) || !c.journalEnabled() {
				return nil, fmt.Errorf("%w: member %q has no conditional journal", ErrDatabaseTransactionUnsupportedLane, validated[i].Name)
			}
		}
		result[i] = checkpointGroupMember{
			name: strings.Clone(validated[i].Name), nameDigest: sha256.Sum256([]byte(validated[i].Name)),
			collection: c, storeID: c.storeID, journalID: c.journalID,
		}
	}
	return result, nil
}
