package durable

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// CheckpointGroupHasMember inspects dir for an existing checkpoint.vgc or
// checkpoint.roots sidecar without claiming writer locks and reports whether a
// checkpoint sidecar exists and whether it currently includes the named member.
func CheckpointGroupHasMember(dir, name string) (hasSidecar bool, hasMember bool, err error) {
	if dir == "" || name == "" {
		return false, false, nil
	}
	hasSidecar, named, err := CheckpointGroupNamesMembers(dir, []string{name})
	if err != nil || !hasSidecar {
		return hasSidecar, false, err
	}
	return true, named[0], nil
}

// CheckpointGroupNamesMembers is CheckpointGroupHasMember for several names
// with one sidecar read: named[i] reports whether the durable membership
// includes names[i].
func CheckpointGroupNamesMembers(dir string, names []string) (hasSidecar bool, named []bool, err error) {
	if dir == "" {
		return false, nil, nil
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return false, nil, nil
		}
		return false, nil, err
	}
	defer func() { _ = root.Close() }()

	digests := make([][sha256.Size]byte, len(names))
	for i := range names {
		digests[i] = sha256.Sum256([]byte(names[i]))
	}
	named = make([]bool, len(names))
	mark := func(digest [sha256.Size]byte) {
		for i := range digests {
			if digests[i] == digest {
				named[i] = true
			}
		}
	}
	log := &TxnLog{root: root}
	file, cert, certErr := openCheckpointGroupCertificateFlags(log, os.O_RDONLY)
	if certErr == nil {
		_ = file.Close()
		for _, member := range cert.members {
			mark(member.nameDigest)
		}
		return true, named, nil
	}
	if !errors.Is(certErr, os.ErrNotExist) {
		return true, nil, certErr
	}
	if _, statErr := root.Lstat(ExactRootVectorFilename); errors.Is(statErr, os.ErrNotExist) {
		return false, nil, nil
	} else if statErr != nil {
		return false, nil, statErr
	}
	vector, rvErr := ReadExactRootVector(filepath.Join(dir, ExactRootVectorFilename))
	if rvErr != nil {
		return true, nil, rvErr
	}
	for _, member := range vector.Members {
		mark(member.NameDigest)
	}
	return true, named, nil
}

// CreateAndAddMember atomically creates a fresh empty table inside the
// CheckpointGroup's directory, publishes it to path, opens it under checkpoint
// recovery authorization, and adds it to the live CheckpointGroup. Only the
// live CheckpointGroup owner may create new member files inside a certified
// directory; standalone Create/Open continue to fail closed.
func (g *CheckpointGroup) CreateAndAddMember(
	name, path string,
	options Options,
) (*os.File, *Table, error) {
	if g == nil {
		return nil, nil, ErrCheckpointGroupOwned
	}
	if name == "" {
		return nil, nil, ErrTableName
	}
	if path == "" || filepath.Base(path) == "." || filepath.Base(path) == ".." {
		return nil, nil, fmt.Errorf("%w: invalid lazy member path %q", ErrTxnTable, path)
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if err := g.checkUsableLocked(); err != nil {
		return nil, nil, err
	}
	if g.byName[name] != nil {
		return nil, nil, fmt.Errorf("%w: member %q already exists", ErrCheckpointGroupOwned, name)
	}
	if len(g.members)+1 > checkpointGroupMemberLimit(g.walBacked) {
		return nil, nil, fmt.Errorf("%w: checkpoint group member limit exceeded", ErrTxnTable)
	}
	if g.log == nil || g.log.root == nil || g.log.dir == "" {
		return nil, nil, ErrCheckpointGroupCorrupt
	}
	dirInfo, statErr := os.Stat(filepath.Dir(path))
	if statErr != nil {
		return nil, nil, statErr
	}
	if !os.SameFile(dirInfo, g.log.rootInfo) {
		return nil, nil, ErrTransactionLogDirectoryMismatch
	}
	baseName := filepath.Base(path)
	path = filepath.Join(g.log.dir, baseName)
	if _, statErr := g.log.root.Lstat(baseName); statErr == nil {
		return nil, nil, fmt.Errorf("%w: lazy member %q already exists on disk", ErrTxnTable, baseName)
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return nil, nil, statErr
	}

	tmpFile, err := os.CreateTemp(g.log.dir, "."+baseName+".tmp-")
	if err != nil {
		return nil, nil, err
	}
	tmpPath := tmpFile.Name()
	cleanupPaths := func(paths ...string) {
		for _, p := range paths {
			if p == "" {
				continue
			}
			_ = os.Remove(p)
			_ = os.Remove(RecoveryJournalPath(p))
		}
	}
	if err := tmpFile.Chmod(0o600); err != nil {
		_ = tmpFile.Close()
		cleanupPaths(tmpPath)
		return nil, nil, err
	}
	tmpCol, err := createTableWithNamespace(tmpFile, options, true)
	if err != nil {
		_ = tmpFile.Close()
		cleanupPaths(tmpPath)
		return nil, nil, err
	}
	if err := errors.Join(tmpCol.Close(), tmpFile.Close()); err != nil {
		cleanupPaths(tmpPath)
		return nil, nil, err
	}

	tmpJournal := RecoveryJournalPath(tmpPath)
	dstJournal := RecoveryJournalPath(path)
	if _, statErr := os.Lstat(tmpJournal); statErr == nil {
		if err := os.Link(tmpJournal, dstJournal); err != nil {
			cleanupPaths(tmpPath, path)
			return nil, nil, err
		}
		if err := os.Remove(tmpJournal); err != nil && !errors.Is(err, os.ErrNotExist) {
			cleanupPaths(tmpPath, path)
			return nil, nil, err
		}
		if err := syncTxnLogDirectory(g.log.root); err != nil {
			cleanupPaths(tmpPath, path)
			return nil, nil, journalCommitOutcomeUnknown(err)
		}
	} else if !errors.Is(statErr, os.ErrNotExist) {
		cleanupPaths(tmpPath)
		return nil, nil, statErr
	}

	if err := os.Link(tmpPath, path); err != nil {
		cleanupPaths(tmpPath, path)
		return nil, nil, err
	}
	if err := os.Remove(tmpPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		cleanupPaths(tmpPath, path)
		return nil, nil, err
	}
	if err := syncTxnLogDirectory(g.log.root); err != nil {
		cleanupPaths(path)
		return nil, nil, journalCommitOutcomeUnknown(err)
	}

	finalFile, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		cleanupPaths(path)
		return nil, nil, err
	}
	openOpts := options
	openOpts.Indexes = nil
	finalCol, err := openTable(finalFile, openOpts, collectionOpenConfig{
		checkpointGroupRecovery: true,
	})
	if err != nil {
		_ = finalFile.Close()
		cleanupPaths(path)
		return nil, nil, err
	}

	member := NamedTable{Name: name, Table: finalCol}
	if g.walBacked {
		err = g.addMemberWALBackedLocked(member)
	} else {
		err = g.addMemberLegacyLocked(member)
	}
	if err != nil {
		_ = finalCol.Close()
		_ = finalFile.Close()
		if !errors.Is(err, ErrCommitOutcomeUnknown) {
			cleanupPaths(path)
			_ = syncTxnLogDirectory(g.log.root)
		}
		return nil, nil, err
	}
	return finalFile, finalCol, nil
}

// AddMember atomically adds a fresh, empty table (such as a lazily
// materialized split/schema transition capture table) to an active
// CheckpointGroup. It first checkpoints the existing members, validates the new
// table and directory membership, atomically replaces checkpoint.roots or
// checkpoint.vgc on disk, and only then binds the member into the live group.
// Calling AddMember again with the already-owned (Name, Table) pair is a
// no-op.
func (g *CheckpointGroup) AddMember(member NamedTable) error {
	if g == nil {
		return ErrCheckpointGroupOwned
	}
	if member.Name == "" {
		return ErrTableName
	}
	if member.Table == nil {
		return fmt.Errorf("%w: nil table %q", ErrTxnTable, member.Name)
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if err := g.checkUsableLocked(); err != nil {
		return err
	}
	if existing := g.byName[member.Name]; existing != nil {
		if existing == member.Table {
			return nil
		}
		return fmt.Errorf("%w: member %q already owned by another handle", ErrCheckpointGroupOwned, member.Name)
	}
	if len(g.members)+1 > checkpointGroupMemberLimit(g.walBacked) {
		return fmt.Errorf("%w: checkpoint group member limit exceeded", ErrTxnTable)
	}
	if g.walBacked {
		return g.addMemberWALBackedLocked(member)
	}
	return g.addMemberLegacyLocked(member)
}

func (g *CheckpointGroup) addMemberWALBackedLocked(member NamedTable) error {
	if g.rootVectorSequence > math.MaxUint64-2 {
		return ErrCheckpointGroupSequence
	}
	if err := g.checkpointWALBackedLocked(); err != nil {
		return err
	}
	g.log.commitMu.Lock()
	defer g.log.commitMu.Unlock()
	if g.log.checkpointGroup != g {
		return ErrCheckpointGroupOwned
	}
	if g.log.poison != nil {
		return fmt.Errorf("%w: %w", ErrTxnLogPoisoned, g.log.poison)
	}

	c := member.Table
	nameDigest := sha256.Sum256([]byte(member.Name))
	for _, existing := range g.members {
		if existing.collection == c || existing.nameDigest == nameDigest {
			return fmt.Errorf("%w: duplicate member %q", ErrTxnTable, member.Name)
		}
	}

	order := make([]*Table, 0, len(g.members)+1)
	for _, existing := range g.members {
		order = append(order, existing.collection)
	}
	order = append(order, c)
	sortTableSnapshotOrder(order)
	for _, col := range order {
		col.writer.Lock()
	}
	defer func() {
		for i := len(order) - 1; i >= 0; i-- {
			order[i].writer.Unlock()
		}
	}()

	if c.closed || c.file == nil || c.checkpointGroup.Load() != nil ||
		c.checkpointGroupRetired.Load() || c.onlineCompactionFlight.Load() {
		return ErrCheckpointGroupOwned
	}
	if g.opts.WALBackedAdoptExisting {
		if !walBackedAdoptableMember(c) {
			return fmt.Errorf("%w: member %q is not adoptable into WAL-backed checkpoint group", ErrDatabaseTransactionUnsupportedLane, member.Name)
		}
	} else if !walBackedCheckpointLaneSupported(c) {
		return fmt.Errorf("%w: member %q is not a journal-less buffered table", ErrDatabaseTransactionUnsupportedLane, member.Name)
	}
	if c.Len() != 0 {
		return fmt.Errorf("%w: lazy member %q must be empty", ErrCheckpointGroupCorrupt, member.Name)
	}
	if c.Generation() == 0 || c.Generation() != c.DurableGeneration() ||
		(c.journal != nil && c.journal.Cursor() != 0) {
		return fmt.Errorf("%w: lazy member %q has unflushed state", ErrCheckpointGroupCorrupt, member.Name)
	}
	matches, err := storeio.FileMatchesDirectory(g.log.rootInfo, c.file)
	if err != nil {
		return fmt.Errorf("vibedb: prove lazy member %q directory: %w", member.Name, err)
	}
	if !matches {
		return ErrTransactionLogDirectoryMismatch
	}
	for _, existing := range g.members {
		if existing.storeID == c.storeID ||
			(c.journalID != ([16]byte{}) && existing.journalID == c.journalID) {
			return fmt.Errorf("%w: duplicate member identity for %q", ErrTxnTable, member.Name)
		}
	}

	newMember := checkpointGroupMember{
		name:       strings.Clone(member.Name),
		nameDigest: nameDigest,
		collection: c,
		storeID:    c.storeID,
		journalID:  c.journalID,
	}
	nextMembers := make([]checkpointGroupMember, len(g.members)+1)
	copy(nextMembers, g.members)
	nextMembers[len(g.members)] = newMember
	slices.SortFunc(nextMembers, func(a, b checkpointGroupMember) int {
		return strings.Compare(a.name, b.name)
	})
	if err := validateCheckpointGroupDirectoryMembership(g.log, nextMembers); err != nil {
		return err
	}
	if err := reflushWALBackedPendingLocked(order); err != nil {
		return g.poisonLocked(err)
	}

	// Members joining or leaving at a later index stay out of (or in) the
	// vector until a checkpoint's cut reaches that index.
	vectorMembers := walBackedVectorMembers(nil, nextMembers, g.applied)
	nextVector, err := buildWALBackedRootVectorLocked(
		vectorMembers,
		g.rootVectorSequence+1,
		walBackedCut(g.walGroupID, g.walLineage, g.applied),
	)
	if err != nil {
		return err
	}
	rvPath := filepath.Join(g.log.dir, ExactRootVectorFilename)
	newRV, replaceErr := replaceExactRootVectorAtomic(g.log, g.rootVectorCheckpoint, rvPath, nextVector)
	if replaceErr != nil {
		g.rootVectorCheckpoint = nil
		return g.poisonLocked(journalCommitOutcomeUnknown(replaceErr))
	}
	g.rootVectorCheckpoint = newRV

	if g.opts.WALBackedAdoptExisting {
		if err := adoptTableForWALBackedLocked(c); err != nil {
			return g.poisonLocked(err)
		}
	}
	selected, floors, err := newRV.Read()
	if err != nil {
		return g.poisonLocked(journalCommitOutcomeUnknown(err))
	}
	if err := installWALBackedMemberFloors(vectorMembers, floors); err != nil {
		return g.poisonLocked(err)
	}

	g.log.registerTableLocked(c)
	c.checkpointGroup.Store(g)
	// The new member's budget window starts at the add, not at zero.
	c.walBackedRetiredBaseline.Store(c.reclaimer.Stats().RetiredBytes)
	g.rootVectorSequence = selected.Sequence
	g.members = nextMembers
	g.namedMembers = checkpointNamedMembers(nextMembers)
	g.byName[newMember.name] = c
	return nil
}

func (g *CheckpointGroup) addMemberLegacyLocked(member NamedTable) error {
	if g.sequence >= math.MaxUint64-1 {
		return ErrCheckpointGroupSequence
	}
	if err := g.checkpointLocked(); err != nil {
		return err
	}
	g.log.commitMu.Lock()
	defer g.log.commitMu.Unlock()
	if g.log.checkpointGroup != g {
		return ErrCheckpointGroupOwned
	}
	if g.log.poison != nil {
		return fmt.Errorf("%w: %w", ErrTxnLogPoisoned, g.log.poison)
	}
	if g.log.marker == nil || g.file == nil {
		return ErrCheckpointGroupCorrupt
	}

	c := member.Table
	nameDigest := sha256.Sum256([]byte(member.Name))
	for _, existing := range g.members {
		if existing.collection == c || existing.nameDigest == nameDigest {
			return fmt.Errorf("%w: duplicate member %q", ErrTxnTable, member.Name)
		}
	}

	order := make([]*Table, 0, len(g.members)+1)
	for _, existing := range g.members {
		order = append(order, existing.collection)
	}
	order = append(order, c)
	sortTableSnapshotOrder(order)
	for _, col := range order {
		col.writer.Lock()
	}
	defer func() {
		for i := len(order) - 1; i >= 0; i-- {
			order[i].writer.Unlock()
		}
	}()

	if c.closed || c.file == nil || c.checkpointGroup.Load() != nil ||
		c.checkpointGroupRetired.Load() || c.onlineCompactionFlight.Load() {
		return ErrCheckpointGroupOwned
	}
	if !databaseTxnLaneSupported(c) || !c.journalEnabled() {
		return fmt.Errorf("%w: member %q has no conditional journal", ErrDatabaseTransactionUnsupportedLane, member.Name)
	}
	if c.journal.Cursor() != 0 {
		return fmt.Errorf("%w: lazy member %q journal is not empty", ErrTxnTable, member.Name)
	}
	if c.Len() != 0 {
		return fmt.Errorf("%w: lazy member %q must be empty", ErrCheckpointGroupCorrupt, member.Name)
	}
	if c.Generation() == 0 || c.Generation() != c.DurableGeneration() {
		return fmt.Errorf("%w: lazy member %q has unflushed state", ErrCheckpointGroupCorrupt, member.Name)
	}
	matches, err := storeio.FileMatchesDirectory(g.log.rootInfo, c.file)
	if err != nil {
		return fmt.Errorf("vibedb: prove lazy member %q directory: %w", member.Name, err)
	}
	if !matches {
		return ErrTransactionLogDirectoryMismatch
	}
	for _, existing := range g.members {
		if existing.storeID == c.storeID || existing.journalID == c.journalID {
			return fmt.Errorf("%w: duplicate member identity for %q", ErrTxnTable, member.Name)
		}
	}

	newMember := checkpointGroupMember{
		name:       strings.Clone(member.Name),
		nameDigest: nameDigest,
		collection: c,
		storeID:    c.storeID,
		journalID:  c.journalID,
	}
	nextMembers := make([]checkpointGroupMember, len(g.members)+1)
	copy(nextMembers, g.members)
	nextMembers[len(g.members)] = newMember
	slices.SortFunc(nextMembers, func(a, b checkpointGroupMember) int {
		return strings.Compare(a.name, b.name)
	})
	if err := validateCheckpointGroupDirectoryMembership(g.log, nextMembers); err != nil {
		return err
	}

	nextCert := g.certificateLocked()
	nextCert.sequence = g.sequence + 1
	nextCert.applied = g.certApplied.Load()
	nextCert.txnHighWater = g.certTxn.Load()
	nextCert.maxApplySpan = g.certMaxApplySpan
	nextCert.maxSpanTxn = g.certMaxSpanTxn
	nextCert.maxSpanFirst = g.certMaxSpanFirst
	nextCert.maxSpanLast = g.certMaxSpanLast
	nextCert.members = nextMembers
	if nextCert.retentionApplied != 0 {
		nextCert.retentionCommitment = checkpointRetentionSealCommitment(nextCert, nextCert.retentionApplied)
	}

	newFile, mayBePublished, err := createCheckpointGroupCertificate(g.log, nextCert)
	if err != nil {
		if mayBePublished {
			return g.poisonLocked(journalCommitOutcomeUnknown(err))
		}
		return err
	}
	newInfo, statErr := newFile.Stat()
	if statErr != nil {
		_ = newFile.Close()
		return g.poisonLocked(journalCommitOutcomeUnknown(statErr))
	}
	oldFile := g.file
	g.file = newFile
	g.fileInfo = newInfo
	if oldFile != nil {
		_ = oldFile.Close()
	}

	if g.opts.BufferedJournalWrites && c.journal != nil {
		_ = c.journal.SetBufferedWrites(true)
	}
	if !g.walBacked {
		pinCheckpointGroupAdaptiveJournalLocked(c)
	}
	g.log.registerTableLocked(c)
	c.checkpointGroup.Store(g)
	g.sequence = nextCert.sequence
	g.members = nextMembers
	g.namedMembers = checkpointNamedMembers(nextMembers)
	g.byName[newMember.name] = c
	g.retentionCommitment = nextCert.retentionCommitment
	return nil
}
