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
	"runtime"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/internal/storeio"
)

const (
	defaultWALBackedCheckpointEvery uint64 = 4096
	// defaultWALBackedCheckpointBytes is the default per-member budget of
	// superseded copy-on-write bytes a WAL-backed group lets accumulate
	// between durable roots. It bounds both the space those pages hold and the
	// work (and so the latency) of the checkpoint that releases them.
	defaultWALBackedCheckpointBytes uint64 = 4 << 20
	// walBackedLogicalBudgetFactor scales CheckpointBytes into the group's
	// logical-bytes budget, which bounds the WAL suffix a crash replays even
	// when updates supersede few pages (for example in-place overlay edits).
	walBackedLogicalBudgetFactor = 8
)

var (
	walBackedCutDomain = []byte("vibedb/checkpoint-group/wal-backed-cut/v1\x00")
	// walBackedCheckpointAfterMemberFlushHook is a test-only fault hook invoked
	// after each member finishes flushing during checkpointWALBackedLocked,
	// before checkpoint.roots is published.
	walBackedCheckpointAfterMemberFlushHook func(memberName string) error
)

// IsWALBacked reports whether the checkpoint group operates in exact-root-vector
// WAL-backed mode (no per-member .rjournal sidecars, no txn.vtm marker, and
// checkpoint.roots as the atomic multi-table durability authority).
func (g *CheckpointGroup) IsWALBacked() bool {
	return g != nil && g.walBacked
}

// HasWALBackedCheckpointGroup reports whether this table is exclusively
// owned by a WAL-backed CheckpointGroup.
func (c *Table) HasWALBackedCheckpointGroup() bool {
	if c == nil {
		return false
	}
	group := c.checkpointGroup.Load()
	return group != nil && group.walBacked
}

func (c *Table) walBackedCheckpointGroup() bool {
	if c == nil {
		return false
	}
	group := c.checkpointGroup.Load()
	return group != nil && group.walBacked
}

func walBackedCheckpointLaneSupported(c *Table) bool {
	return walBackedCheckpointLaneSupportedMode(c, false)
}

func walBackedCheckpointLaneSupportedMode(c *Table, adoptExisting bool) bool {
	if c == nil || !c.buffered() || c.options.RecoveryJournal || c.journalEnabled() {
		return false
	}
	if !adoptExisting && (c.journalID != ([16]byte{}) || c.options.SealedRecoveryJournalBytes != 0) {
		return false
	}
	return true
}

func walBackedAdoptableMember(c *Table) bool {
	if c == nil || c.closed || c.file == nil {
		return false
	}
	return c.buffered() || databaseTxnLaneSupported(c)
}

func adoptTableForWALBackedLocked(c *Table) error {
	if c.journal != nil {
		if err := c.journal.Close(); err != nil {
			return err
		}
		c.journal = nil
	}
	if c.file != nil {
		journalPath := RecoveryJournalPath(c.file.Name())
		// Truncate to zero bytes to reclaim all preallocated .rjournal disk
		// blocks while keeping the sidecar path present for callers that manage
		// sidecar paths alongside primary .vjc files.
		if err := os.Truncate(journalPath, 0); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	c.options.Durability = DurabilityBufferedVisible
	c.options.RecoveryJournal = false
	return nil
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
	return appendWALBackedRootsLocked(nil, members, sequence, cut)
}

func appendWALBackedRootsLocked(dst []RootVectorMember, members []checkpointGroupMember, sequence uint64, cut RootVectorCut) (RootVector, error) {
	vectorMembers := slices.Grow(dst[:0], len(members))[:len(members)]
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
				var err error
				if floor.MaxFileEnd != 0 {
					err = member.collection.installExactRootRecoveryFloorAndFileEnd(floor.Generation, floor.MaxFileEnd)
				} else {
					err = member.collection.installExactRootRecoveryFloor(floor.Generation)
				}
				if err != nil {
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
	members []NamedTable,
	options CheckpointGroupOptions,
	seed *CheckpointGroupSeed,
) (*CheckpointGroup, error) {
	adoptExisting := options.WALBackedAdoptExisting
	// A seed is an imported cut: the members already hold the durable image
	// of seed.Applied (a received snapshot), witnessed by exact generations,
	// and the first root vector names that image at that cut. Activation is
	// the one vector publication; there is no pending seed interval.
	var imported uint64
	if seed != nil {
		applied, _, _, err := checkpointGroupSeedProfile(*seed)
		if err != nil {
			return nil, err
		}
		if !adoptExisting {
			return nil, fmt.Errorf("%w: an imported WAL-backed cut adopts its members", ErrCheckpointGroupSequence)
		}
		imported = applied
	}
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
	if seed != nil {
		if err := foldImportedWALBackedMembers(ordered, seed.Images); err != nil {
			return nil, err
		}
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
		if member.collection.Len() != 0 && (!adoptExisting || member.collection != options.BootstrapTable) &&
			!importedWALBackedImage(member.collection, seed) {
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
		ordered, 1, walBackedCut(groupID, lineage, imported),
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

	byName := make(map[string]*Table, len(ordered))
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
		applied:              imported,
		txn:                  imported,
	}
	group.certApplied.Store(imported)
	group.certTxn.Store(imported)
	group.foldedTxn.Store(imported)
	group.visibleApplied.Store(imported)
	group.visibleTxn.Store(imported)
	for _, collection := range order {
		collection.checkpointGroup.Store(group)
	}
	log.checkpointGroup = group
	return group, nil
}

// foldImportedWALBackedMembers makes every imported member's image durable
// in its own root before the first vector names it: the received rows were
// staged through ordinary single-table writes, and adoption discards any
// recovery journal. A witness must name a member, at most once.
func foldImportedWALBackedMembers(members []checkpointGroupMember, images []CheckpointGroupSeedImage) error {
	for i, image := range images {
		if image.Table == nil || image.Generation == 0 ||
			!slices.ContainsFunc(members, func(m checkpointGroupMember) bool { return m.collection == image.Table }) ||
			slices.ContainsFunc(images[:i], func(prior CheckpointGroupSeedImage) bool { return prior.Table == image.Table }) {
			return fmt.Errorf("%w: imported image witness", ErrCheckpointGroupSeedChanged)
		}
	}
	for _, member := range members {
		member.collection.writer.Lock()
		pending := member.collection.journal == nil || member.collection.journal.Cursor() != 0
		member.collection.writer.Unlock()
		if pending {
			if err := member.collection.Flush(); err != nil {
				return err
			}
		}
	}
	return nil
}

// importedWALBackedImage reports whether seed witnesses c's exact current
// image. The caller holds c's writer.
func importedWALBackedImage(c *Table, seed *CheckpointGroupSeed) bool {
	if seed == nil {
		return false
	}
	for _, image := range seed.Images {
		if image.Table == c {
			return image.Generation == c.Generation()
		}
	}
	return false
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
	seenNames := make(map[string]struct{}, len(requests))
	seenStores := make(map[[16]byte]int, len(requests))
	for i := range requests {
		if names[i] == "" {
			return abort(collections[:i], ErrTableName)
		}
		if _, dup := seenNames[names[i]]; dup {
			return abort(collections[:i], fmt.Errorf("%w: duplicate member %q", ErrTxnTable, names[i]))
		}
		seenNames[names[i]] = struct{}{}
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

	byName := make(map[string]*Table, len(members))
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
	}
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

func (g *CheckpointGroup) updateWALBackedLocked(
	update checkpointGroupUpdate,
	members []NamedTable,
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
		if owned := g.byName[member.Name]; owned == nil || owned != member.Table {
			return fmt.Errorf(
				"%w: member %q is outside the fixed group",
				ErrCheckpointGroupOwned, member.Name,
			)
		}
	}
	if g.txn >= math.MaxUint64-1 || g.rootVectorSequence > math.MaxUint64-2 {
		return ErrCheckpointGroupSequence
	}

	if g.txn-g.certTxn.Load() >= g.opts.CheckpointEvery {
		before := g.physicalCheckpoints.Load()
		if err := g.checkpointWALBackedLocked(); err != nil {
			return err
		}
		if g.physicalCheckpoints.Load() != before {
			g.periodicCheckpoints.Add(1)
		}
	} else if g.walBackedBudgetExceededLocked(members) {
		before := g.physicalCheckpoints.Load()
		if err := g.checkpointWALBackedLocked(); err != nil {
			return err
		}
		if g.physicalCheckpoints.Load() != before {
			g.budgetCheckpoints.Add(1)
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

	for _, member := range dirty {
		member.Table.walBackedSupersededBeforeUpdate = member.Table.walBackedSupersededBytes()
	}
	certificationRetry := false
	pressureRetry := false
	for attempt := 0; attempt < 3; attempt++ {
		err = g.commitTransitionWALBackedLocked(g.txn+1, update.lastApplied, dirty, batch.byName, limits)
		if isExactCheckpointGroupCertificationRequired(err) {
			if certificationRetry {
				return err
			}
			certificationRetry = true
			// WAL-backed groups have no per-member recovery journal to certify;
			// fold all members and publish checkpoint.roots before retrying so
			// table-local structural splits operate on a certified cut.
			before := g.physicalCheckpoints.Load()
			if err := g.checkpointWALBackedLocked(); err != nil {
				return err
			}
			if g.physicalCheckpoints.Load() != before {
				g.pressureCheckpoints.Add(1)
			}
			continue
		}
		if errors.Is(err, errCheckpointGroupCertificationRequired) {
			return err
		}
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
				g.walBackedLogicalBytes += uint64(totalBytes)
				for _, member := range dirty {
					member.Table.noteWALBackedUpdateSuperseded()
				}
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
	dirty []NamedTable,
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
		g.batch.order = make([]NamedTable, len(dirty))
	} else {
		g.batch.order = g.batch.order[:len(dirty)]
	}
	order := g.batch.order
	copy(order, dirty)
	sortNamedTableSnapshotOrder(order)
	for i := range order {
		order[i].Table.writer.Lock()
	}
	defer func() {
		for i := len(order) - 1; i >= 0; i-- {
			order[i].Table.writer.Unlock()
		}
		clear(order)
		g.batch.order = g.batch.order[:0]
	}()

	for i := range order {
		c := order[i].Table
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
				order[i].Table.unwindStagedPrimaryBatch(&staged[i])
			}
		}
		clear(staged)
		g.batch.staged = g.batch.staged[:0]
	}()
	for i := range order {
		c := order[i].Table
		st, stageErr := c.stagePrimaryBatchConditionalLocked(byName[order[i].Name])
		if stageErr != nil {
			return stageErr
		}
		if !st.live {
			return fmt.Errorf("%w: staged empty member %q", ErrTxnTable, order[i].Name)
		}
		staged[i] = st
		stagedLive = i + 1
	}

	// Publish all dirty members atomically in RAM. Durability is guaranteed by
	// the external Raft WAL up to the next exact-root-vector checkpoint.
	for i := range order {
		order[i].Table.snapshotGate.Lock()
	}
	for i := range order {
		c := order[i].Table
		c.batchPrimaryAdmitted = c.batchPrimaryAdmitted[:0]
		c.publishPrimaryBatchGateHeld(staged[i])
		staged[i].live = false
	}
	g.visibleTxn.Store(txnID)
	g.visibleApplied.Store(applied)
	for i := len(order) - 1; i >= 0; i-- {
		order[i].Table.snapshotGate.Unlock()
	}
	stagedLive = 0
	// The transition is published. Remove the leaves it emptied and merge the
	// ones it left underfilled now, while their routes are hot, instead of at
	// the next checkpoint. Both are content-preserving structural generations
	// on the device-silent lane: the next checkpoint persists them, and a crash
	// before it replays the WAL, whose deletes record and reclaim the same
	// leaves again.
	for i := range order {
		order[i].Table.reclaimPrimaryLeavesInlineLocked()
	}
	return nil
}

// reclaimPrimaryLeavesInlineLocked removes the primary leaves the preceding
// publication emptied and merges the ones it left underfilled, each bounded by
// its per-fold budget. It runs only on the device-silent structural lane, so
// neither publishes a durable root or certifies the owning group. Failures are
// best-effort, exactly as at a fold: the published transition stays intact.
// The caller holds writer.
func (c *Table) reclaimPrimaryLeavesInlineLocked() {
	if c.closed || c.primaryStructuralActive || !c.deviceSilentStructuralLane() {
		return
	}
	if c.primaryEmptyCount > 0 {
		c.reclaimEmptyPrimaryLeavesLocked()
	}
	if c.primaryUnderfilledCount > 0 {
		c.mergeUnderfilledPrimaryLeavesLocked()
	}
}

// walBackedBudgetExceededLocked reports whether the group should checkpoint
// before admitting the next update: the logical bytes applied since the last
// checkpoint reached the logical budget, or a member reached half of a
// bounded staging resource or its superseded-bytes budget. Checking at half
// leaves the other half for the update itself (one transition can publish
// several structural generations), so the bounded staging never refuses a
// publication and the group never takes a pressure checkpoint mid-update.
// Every check reads a maintained counter; none walks pages.
func (g *CheckpointGroup) walBackedBudgetExceededLocked(members []NamedTable) bool {
	if g.walBackedLogicalBytes >= g.opts.CheckpointBytes*walBackedLogicalBudgetFactor {
		return true
	}
	// Only the update's own members: a member's windows grow only under
	// group-held work, and every such step (an update naming it, an index
	// build's checkpointIfDue) checks the member it touches. The check costs
	// the update's width, not the group's.
	for _, member := range members {
		if member.Table.walBackedBudgetExceeded(g.opts.CheckpointBytes) {
			return true
		}
	}
	return false
}

// walBackedBudgetExceeded is one member's share of
// walBackedBudgetExceededLocked. Superseded bytes are the bytes retired since
// the member's last durable root: exactly the extents that root's recovery
// floor still fences from reuse. Extents an open snapshot pins across a
// checkpoint are not counted again, so a long reader cannot cause a storm of
// checkpoints that free nothing.
func (c *Table) walBackedBudgetExceeded(budget uint64) bool {
	if c == nil || c.closed || c.committer == nil || c.cache == nil || c.reclaimer == nil {
		return false
	}
	if queued, slots := c.committer.QueueWindow(); slots != 0 && 2*queued >= slots {
		return true
	}
	if dirty, capacity := c.cache.DirtyWindow(); capacity != 0 && 2*dirty >= capacity {
		return true
	}
	if retired := c.reclaimer.Stats(); retired.Capacity != 0 && 2*retired.Pending >= retired.Capacity {
		return true
	}
	superseded := c.walBackedSupersededBytes()
	return superseded >= budget || c.walBackedSupersededPerUpdate >= budget-superseded
}

// walBackedSupersededBytes is the space this member has superseded since its
// last durable root: the bytes retired since then, which that root's recovery
// floor fences from reuse until the next checkpoint. A fold retires the base
// pages of every leaf it re-places at once, so the count advances in steps of
// at most one fold (bounded by the pending-parent budget). Dirty page-cache
// bytes are deliberately not counted: they include new data and frame-class
// reservations, which are not amplification.
func (c *Table) walBackedSupersededBytes() uint64 {
	if c.reclaimer == nil {
		return 0
	}
	return c.walBackedRetiredBytes() - c.walBackedRetiredBaseline.Load()
}

// walBackedRetiredBytes is the cumulative retired length that a durable root
// can still fence: every retirement except the never-written extents that
// went straight back to the allocator.
func (c *Table) walBackedRetiredBytes() uint64 {
	return c.reclaimer.Stats().RetiredBytes - c.neverDurableReclaimedBytes.Load()
}

// noteWALBackedUpdateSuperseded folds the superseded bytes the update just added
// into a decaying peak per update. walBackedBudgetExceeded adds it
// to the superseded bytes, so the group checkpoints before the update that
// would cross the budget rather than after it.
func (c *Table) noteWALBackedUpdateSuperseded() {
	var delta uint64
	if now := c.walBackedSupersededBytes(); now > c.walBackedSupersededBeforeUpdate {
		delta = now - c.walBackedSupersededBeforeUpdate
	}
	c.walBackedSupersededPerUpdate = max(delta, c.walBackedSupersededPerUpdate-c.walBackedSupersededPerUpdate/8)
}

func (c *Table) hasPendingWALBackedStateLocked() bool {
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

// memberPublishedPastDurable reports whether a member published a
// device-silent generation outside a group transition (a snapshot fold, or a
// catalog publication such as an online index), which leaves the group's
// transaction counters unchanged but still needs a member flush and a fresh
// checkpoint.roots. The loads are advisory: such publications hold the group
// owner, and a racing reader fold is content-equivalent and caught by the next
// checkpoint.
func (g *CheckpointGroup) memberPublishedPastDurable() bool {
	for _, member := range g.members {
		c := member.collection
		if state := c.state.Load(); state != nil && state != c.durableState.Load() {
			return true
		}
	}
	return false
}

func (g *CheckpointGroup) checkpointWALBackedLocked() error {
	departed, err := g.foldWALBackedLocked()
	if err != nil {
		return err
	}
	if len(departed) == 0 && !g.memberIntentsSettledByCut() {
		return nil
	}
	return g.finishWALBackedMembershipLocked(departed)
}

// memberIntentsSettledByCut reports whether the member intents hold more
// entries than pending members, so some can be settled.
func (g *CheckpointGroup) memberIntentsSettledByCut() bool {
	if len(g.memberIntents) == 0 {
		return false
	}
	pending := 0
	for _, m := range g.members {
		if m.joinedAt != 0 || m.leftAt != 0 {
			pending++
		}
	}
	return pending != len(g.memberIntents)
}

func (g *CheckpointGroup) foldWALBackedLocked() ([]checkpointGroupMember, error) {
	if g.foldedTxn.Load() == g.txn && g.certTxn.Load() == g.txn && !g.memberPublishedPastDurable() {
		return nil, nil
	}
	if g.rootVectorSequence > math.MaxUint64-2 {
		return nil, ErrCheckpointGroupSequence
	}

	g.walBackedCheckpointing.Store(true)
	defer g.walBackedCheckpointing.Store(false)
	for _, member := range g.members {
		if superseded := member.collection.walBackedSupersededBytes(); superseded > g.peakSupersededBytes.Load() {
			g.peakSupersededBytes.Store(superseded)
		}
	}

	g.log.commitMu.Lock()
	defer g.log.commitMu.Unlock()

	if err := g.log.runBarriersLocked(memberOperation{group: g, phase: foldWAL}); err != nil {
		return nil, err
	}

	// Capture every member's durable root image under writer locks in snapshot order.
	if len(g.members) > storeio.RootVectorMaxMembers {
		return nil, g.poisonLocked(storeio.ErrRootVectorMember)
	}
	// The order buffer lives on the group and grows with membership, so a
	// steady-state checkpoint allocates nothing whatever the member count.
	order := slices.Grow(g.walBackedOrder[:0], len(g.members))[:len(g.members)]
	g.walBackedOrder = order
	for i := range g.members {
		order[i] = g.members[i].collection
	}
	sortTableSnapshotOrder(order)
	scratch := borrowRootReader()
	defer scratch.release()
	if err := g.publishWALBackedRootsLocked(order, scratch); err != nil {
		return nil, err
	}

	for _, c := range order {
		c.walBackedRetiredBaseline.Store(c.walBackedRetiredBytes())
	}
	g.walBackedLogicalBytes = 0
	g.foldedTxn.Store(g.txn)
	g.certTxn.Store(g.txn)
	g.certApplied.Store(g.applied)
	g.certificateSyncs.Add(1)
	g.barrierSyncs.Add(1)
	g.checkpoints.Add(1)
	return g.settleWALBackedMembershipLocked(), nil
}

// Publish the folded members' roots and read them back. A valid older bank can
// survive a torn publication.
// Never certify the new cut or release its predecessor on that evidence.
// reflushWALBackedPendingLocked makes every member durable at the cut about to
// be published. A member image pairs durableState's root with the
// writer-current free lineage, and a reader fold may have published
// device-silently since the member flush; flushing here, under the writers the
// caller holds, leaves nothing able to publish in between.
func reflushWALBackedPendingLocked(order []*Table) error {
	for _, c := range order {
		if !c.hasPendingWALBackedStateLocked() {
			continue
		}
		if err := c.checkpointBufferedLocked(); err != nil {
			return err
		}
	}
	return nil
}

func (g *CheckpointGroup) publishWALBackedRootsLocked(order []*Table, scratch *ExactRootVectorScratch) error {
	for _, c := range order {
		c.writer.Lock()
	}
	if err := reflushWALBackedPendingLocked(order); err != nil {
		for i := len(order) - 1; i >= 0; i-- {
			order[i].writer.Unlock()
		}
		return g.poisonLocked(err)
	}
	// Members joining or leaving at a later index than the cut stay out of
	// (or in) this vector; see AddMemberAt.
	published := walBackedVectorMembers(g.walBackedVector, g.members, g.applied)
	if len(published) != len(g.members) {
		g.walBackedVector = published
	}
	vector, err := appendWALBackedRootsLocked(scratch.outgoing, published, g.rootVectorSequence+1, walBackedCut(g.walGroupID, g.walLineage, g.applied))
	for i := len(order) - 1; i >= 0; i-- {
		order[i].writer.Unlock()
	}
	if err != nil {
		return g.poisonLocked(err)
	}
	scratch.outgoing = vector.Members
	if walBackedMembershipCrossesCut(g.members, g.applied) {
		// The published membership changes at this cut. A bank pair proves
		// one member identity (and its geometry follows the count), so the
		// vector goes to a replacement file renamed over the current one.
		rvPath := filepath.Join(g.log.dir, ExactRootVectorFilename)
		next, replaceErr := replaceExactRootVectorAtomic(g.log, g.rootVectorCheckpoint, rvPath, vector)
		if replaceErr != nil {
			g.rootVectorCheckpoint = nil
			return g.poisonLocked(journalCommitOutcomeUnknown(replaceErr))
		}
		g.rootVectorCheckpoint = next
	} else if err := g.rootVectorCheckpoint.Publish(vector); err != nil {
		return g.poisonLocked(journalCommitOutcomeUnknown(err))
	}
	selected, floors, err := g.rootVectorCheckpoint.ReadInto(scratch)
	if err != nil {
		return g.poisonLocked(journalCommitOutcomeUnknown(err))
	}
	if !storeio.RootVectorSameContent(selected, vector) {
		return g.poisonLocked(journalCommitOutcomeUnknown(storeio.ErrRootVectorCorrupt))
	}
	if err := g.applyWALBackedFloorsAndTruncateLocked(order, published, floors); err != nil {
		return g.poisonLocked(err)
	}
	g.rootVectorSequence = selected.Sequence
	return nil
}

func (g *CheckpointGroup) applyWALBackedFloorsAndTruncateLocked(
	order []*Table,
	published []checkpointGroupMember,
	floors []RootVectorMemberFloor,
) error {
	for _, c := range order {
		c.writer.Lock()
	}
	defer func() {
		for i := len(order) - 1; i >= 0; i-- {
			order[i].writer.Unlock()
		}
	}()
	if err := installWALBackedMemberFloors(published, floors); err != nil {
		return err
	}
	for _, c := range order {
		if err := c.truncateTailIfSafeLocked(); err != nil {
			return err
		}
	}
	return nil
}

// checkpointGroupMemberLimit is the member count the group's recovery format
// can name: the root-vector bank's own encoding bound for a WAL-backed group,
// and the fixed legacy certificate otherwise.
func checkpointGroupMemberLimit(walBacked bool) int {
	if walBacked {
		return storeio.RootVectorMaxMembers
	}
	return checkpointGroupMaxMembers
}

func checkpointGroupMembersForWALBackedAdopt(
	members []NamedTable,
) ([]checkpointGroupMember, error) {
	if len(members) == 0 || len(members) > storeio.RootVectorMaxMembers {
		return nil, fmt.Errorf("%w: fixed membership size %d", ErrTxnTable, len(members))
	}
	validated, err := validateTxnMembers(members)
	if err != nil {
		return nil, err
	}
	if len(validated) == 0 || len(validated) > storeio.RootVectorMaxMembers {
		return nil, fmt.Errorf("%w: fixed membership size %d", ErrTxnTable, len(validated))
	}
	slices.SortFunc(validated, func(a, b NamedTable) int {
		return strings.Compare(a.Name, b.Name)
	})
	result := make([]checkpointGroupMember, len(validated))
	for i := range validated {
		c := validated[i].Table
		if !walBackedAdoptableMember(c) {
			return nil, fmt.Errorf("%w: member %q is not adoptable into WAL-backed checkpoint group", ErrDatabaseTransactionUnsupportedLane, validated[i].Name)
		}
		result[i] = checkpointGroupMember{
			name: strings.Clone(validated[i].Name), nameDigest: sha256.Sum256([]byte(validated[i].Name)),
			collection: c, storeID: c.storeID, journalID: c.journalID,
		}
	}
	return result, nil
}

var walBackedRetentionDomain = []byte("vibedb/checkpoint-group/wal-backed-retention/v1\x00")

func walBackedRetentionCommitment(groupID, lineage [sha256.Size]byte, applied uint64) [24]byte {
	h := sha256.New()
	_, _ = h.Write(walBackedRetentionDomain)
	_, _ = h.Write(groupID[:])
	_, _ = h.Write(lineage[:])
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], applied)
	_, _ = h.Write(buf[:])
	var sum [sha256.Size]byte
	h.Sum(sum[:0])
	var commitment [24]byte
	copy(commitment[:], sum[:24])
	if commitment == ([24]byte{}) {
		commitment[0] = 1
	}
	return commitment
}

func (g *CheckpointGroup) sealWALBackedRetentionFloorLocked(applied uint64) (CheckpointRetentionWitness, error) {
	if applied == 0 || applied == math.MaxUint64 || applied != g.applied {
		return CheckpointRetentionWitness{}, ErrCheckpointRetentionWitness
	}
	if err := g.checkpointWALBackedLocked(); err != nil {
		return CheckpointRetentionWitness{}, err
	}
	commitment := walBackedRetentionCommitment(g.walGroupID, g.walLineage, applied)
	g.retentionApplied = applied
	g.retentionCommitment = commitment
	return CheckpointRetentionWitness{
		applied:    applied,
		commitment: commitment,
	}, nil
}

func (g *CheckpointGroup) validateWALBackedRetentionWitnessLocked(witness CheckpointRetentionWitness) error {
	if !validCheckpointRetentionWitness(witness) {
		return ErrCheckpointRetentionWitness
	}
	if g.certApplied.Load() < witness.applied {
		return ErrCheckpointRetentionWitness
	}
	expected := walBackedRetentionCommitment(g.walGroupID, g.walLineage, witness.applied)
	if witness.commitment != expected {
		return ErrCheckpointRetentionWitness
	}
	if g.retentionApplied != 0 && g.retentionApplied > witness.applied {
		return ErrCheckpointRetentionWitness
	}
	return nil
}

const walBackedMembershipTempFilename = ExactRootVectorFilename + ".membership.tmp"

func walBackedMarkerID(groupID, lineage [sha256.Size]byte) [16]byte {
	h := sha256.New()
	_, _ = h.Write(walBackedRetentionDomain)
	_, _ = h.Write(groupID[:])
	_, _ = h.Write(lineage[:])
	var sum [sha256.Size]byte
	h.Sum(sum[:0])
	var id [16]byte
	copy(id[:], sum[:16])
	return id
}

func (g *CheckpointGroup) walBackedCertificateLocked() checkpointGroupCertificate {
	members := make([]checkpointGroupMember, len(g.members))
	copy(members, g.members)
	slices.SortFunc(members, func(a, b checkpointGroupMember) int {
		return bytes.Compare(a.nameDigest[:], b.nameDigest[:])
	})
	return checkpointGroupCertificate{
		sequence:     g.rootVectorSequence,
		applied:      g.applied,
		txnHighWater: g.applied,
		markerEpoch:  1,
		markerID:     walBackedMarkerID(g.walGroupID, g.walLineage),
		members:      members,
	}
}

func walBackedCertFromRootVector(vector RootVector) checkpointGroupCertificate {
	members := make([]checkpointGroupMember, len(vector.Members))
	for i, m := range vector.Members {
		members[i] = checkpointGroupMember{
			nameDigest: m.NameDigest,
			storeID:    m.StoreID,
			journalID:  m.JournalID,
		}
	}
	slices.SortFunc(members, func(a, b checkpointGroupMember) int {
		return bytes.Compare(a.nameDigest[:], b.nameDigest[:])
	})
	return checkpointGroupCertificate{
		sequence:     vector.Sequence,
		applied:      vector.Cut.Applied,
		txnHighWater: vector.Cut.Applied,
		markerEpoch:  1,
		markerID:     walBackedMarkerID(vector.Cut.GroupID, vector.Cut.Lineage),
		members:      members,
	}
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

func checkpointGroupMembersForMode(
	members []NamedTable,
	walBacked bool,
) ([]checkpointGroupMember, error) {
	limit := checkpointGroupMemberLimit(walBacked)
	if len(members) == 0 || len(members) > limit {
		return nil, fmt.Errorf("%w: fixed membership size %d", ErrTxnTable, len(members))
	}
	validated, err := validateTxnMembers(members)
	if err != nil {
		return nil, err
	}
	if len(validated) == 0 || len(validated) > limit {
		return nil, fmt.Errorf("%w: fixed membership size %d", ErrTxnTable, len(validated))
	}
	slices.SortFunc(validated, func(a, b NamedTable) int {
		return strings.Compare(a.Name, b.Name)
	})
	result := make([]checkpointGroupMember, len(validated))
	for i := range validated {
		c := validated[i].Table
		if walBacked {
			if !walBackedCheckpointLaneSupported(c) {
				return nil, fmt.Errorf("%w: member %q is not a journal-less buffered table", ErrDatabaseTransactionUnsupportedLane, validated[i].Name)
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
