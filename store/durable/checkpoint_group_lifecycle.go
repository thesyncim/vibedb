package durable

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"strings"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/internal/tablename"
)

// ResetDischargedForCheckpointGroupActivation replaces a fully discharged
// generic marker with the sole canonical pre-certificate baseline. A generic
// recycle preserves its monotonic DCSN in Header.BaseSequence; carrying that
// nonzero base across SQL's descriptor-before-certificate publication would
// make a crash in that seam indistinguishable from loss of a live certificate.
//
// The caller must invoke this before durably publishing checkpoint-group
// activation intent. This method first proves that no live marker record or
// conditional journal can depend on the old marker identity. It then folds and
// syncs every registered ordinary journal before namespace-safely removing and
// reminting only a nonzero-base marker. A clean base-zero owner is an exact
// no-op; a base-zero owner with ordinary staged data is folded without changing
// marker identity. Any uncertain remove/remint outcome poisons the live log and
// every registered table; reopen is then the only recovery path.
func (l *TxnLog) ResetDischargedForCheckpointGroupActivation() error {
	if l == nil {
		return fmt.Errorf("vibedb: transaction log directory is not open")
	}
	checkpointGroupNamespaceLease.Lock()
	defer checkpointGroupNamespaceLease.Unlock()

	l.commitMu.Lock()
	defer l.commitMu.Unlock()
	if l.checkpointGroup != nil || l.checkpointGroupRetired {
		return ErrCheckpointGroupOwned
	}
	if l.poison != nil {
		return fmt.Errorf("%w: %w", ErrTxnLogPoisoned, l.poison)
	}
	if l.root == nil || l.rootInfo == nil {
		return fmt.Errorf("vibedb: transaction log directory is not open")
	}
	if err := l.verifyRootDirectoryLocked(); err != nil {
		return err
	}
	if err := rejectCheckpointGroupCertificate(l.root); err != nil {
		return err
	}
	registered := l.registeredTables()
	for _, collection := range registered {
		if collection == nil {
			return fmt.Errorf("%w: nil registered table", ErrTxnTable)
		}
	}
	sortTableSnapshotOrder(registered)
	for _, collection := range registered {
		collection.writer.Lock()
	}
	defer func() {
		for i := len(registered) - 1; i >= 0; i-- {
			registered[i].writer.Unlock()
		}
	}()
	for _, collection := range registered {
		if collection == nil || collection.closed || collection.journal == nil {
			return fmt.Errorf(
				"%w: checkpoint activation requires live registered journals",
				ErrCheckpointGroupCorrupt,
			)
		}
	}
	// Refuse a live marker before folding an unrelated ordinary journal. Besides
	// minimizing work on a rejected activation, this keeps a marker-integrity
	// refusal byte-stable and makes the ordering independently testable.
	if l.marker != nil {
		if err := l.verifyMarkerDirectoryLocked(); err != nil {
			return err
		}
		decisions, err := rescanTxnLogMarker(l)
		if err != nil {
			return err
		}
		if decisions == nil || decisions.MaxTxnID() != 0 ||
			decisions.MaxDCSN() != 0 || decisions.RetirementCount() != 0 ||
			l.marker.Cursor() != 0 || l.undischarged != 0 {
			return fmt.Errorf(
				"%w: checkpoint activation requires a discharged transaction marker",
				ErrCheckpointGroupCorrupt,
			)
		}
	}
	// A nil resolver is legal only after a complete directory-wide scan proves
	// that every live journal record is ordinary. All registered writers and the
	// transaction commit fence remain held across the scan and folds, so no
	// conditional can appear between proof and consumption.
	for _, collection := range registered {
		holds, err := collection.journalHoldsAnyConditional()
		if err != nil {
			return err
		}
		if holds {
			return fmt.Errorf(
				"%w: checkpoint activation registered journal retains a conditional",
				ErrCheckpointGroupCorrupt,
			)
		}
	}
	holds, err := directoryHoldsAnyConditional(l.root)
	if err != nil {
		return err
	}
	if holds {
		return fmt.Errorf(
			"%w: checkpoint activation directory retains a conditional journal",
			ErrCheckpointGroupCorrupt,
		)
	}
	for _, collection := range registered {
		if collection.journal.Cursor() == 0 {
			continue
		}
		if err := collection.checkpointPastConditionalsLocked(nil, 0); err != nil {
			return fmt.Errorf(
				"vibedb: fold registered journal before checkpoint activation: %w",
				err,
			)
		}
		if collection.journal.Cursor() != 0 {
			return fmt.Errorf(
				"%w: checkpoint activation fold left a live registered journal",
				ErrCheckpointGroupCorrupt,
			)
		}
	}
	if l.marker == nil {
		if err := l.ensureMintedLocked(); err != nil {
			return l.poisonCheckpointGroupActivationBaselineLocked(err)
		}
		if err := l.verifyMarkerDirectoryLocked(); err != nil {
			return l.poisonCheckpointGroupActivationBaselineLocked(err)
		}
		return nil
	}
	if l.marker.Header().BaseSequence == 0 {
		return nil
	}

	marker := l.marker
	l.marker = nil
	l.nextTxnID = 1
	l.undischarged = 0
	if err := marker.Remove(); err != nil {
		return l.poisonCheckpointGroupActivationBaselineLocked(err)
	}
	if checkpointGroupAfterActivationBaselineRemoveHook != nil {
		if err := checkpointGroupAfterActivationBaselineRemoveHook(l); err != nil {
			return l.poisonCheckpointGroupActivationBaselineLocked(err)
		}
	}
	if err := l.ensureMintedLocked(); err != nil {
		return l.poisonCheckpointGroupActivationBaselineLocked(err)
	}
	if err := l.verifyMarkerDirectoryLocked(); err != nil {
		return l.poisonCheckpointGroupActivationBaselineLocked(err)
	}
	if l.marker.Cursor() != 0 || l.marker.Header().BaseSequence != 0 {
		return l.poisonCheckpointGroupActivationBaselineLocked(
			fmt.Errorf("%w: reminted transaction marker is not at cut zero", ErrCheckpointGroupCorrupt),
		)
	}
	return nil
}

func (l *TxnLog) poisonCheckpointGroupActivationBaselineLocked(cause error) error {
	poisoned := journalCommitOutcomeUnknown(fmt.Errorf(
		"vibedb: reset checkpoint activation marker: %w", cause,
	))
	if l.poison != nil {
		poisoned = errors.Join(l.poison, poisoned)
	}
	l.poison = poisoned
	for _, collection := range l.registeredTables() {
		_ = joinCatalogCommitOutcomeUnknown(collection, poisoned)
	}
	return poisoned
}

// rejectCheckpointGroupCertificate prevents every generic catalog recovery
// path from consulting txn.vtm or member journals while the format-0
// certificate is present. The certificate, not txn.vtm, is the commit
// authority; even a read that later fails may otherwise fold an uncertified
// suffix before discovering that it used the wrong resolver.
func rejectCheckpointGroupCertificate(root *os.Root) error {
	if root == nil {
		return ErrCheckpointGroupCorrupt
	}
	_, err := root.Lstat(checkpointGroupFilename)
	switch {
	case err == nil:
		return ErrCheckpointGroupRecoveryRequired
	case !errors.Is(err, os.ErrNotExist):
		return err
	}
	_, err = root.Lstat(ExactRootVectorFilename)
	switch {
	case err == nil:
		return ErrCheckpointGroupRecoveryRequired
	case errors.Is(err, os.ErrNotExist):
		return nil
	default:
		return err
	}
}

// rejectCheckpointGroupCertificateForFile extends the persistent fence to the
// standalone table opener. A caller-owned descriptor does not retain its
// parent directory, so prove its current regular entry and directory identity
// before trusting the sibling-certificate lookup. This is the same descriptor
// identity contract used by transaction recovery.
func rejectCheckpointGroupCertificateForFile(file *os.File) error {
	if file == nil {
		return nil
	}
	root, err := os.OpenRoot(filepath.Dir(file.Name()))
	if err != nil {
		return err
	}
	defer root.Close()
	entry, err := root.Lstat(filepath.Base(file.Name()))
	if err != nil {
		return err
	}
	if !entry.Mode().IsRegular() {
		return ErrTransactionLogDirectoryMismatch
	}
	opened, err := file.Stat()
	if err != nil {
		return err
	}
	if !os.SameFile(opened, entry) {
		return ErrTransactionLogDirectoryMismatch
	}
	return rejectCheckpointGroupCertificate(root)
}

func acquireCheckpointGroupGenericNamespace(file *os.File) (func(), error) {
	checkpointGroupNamespaceLease.RLock()
	if err := rejectCheckpointGroupCertificateForFile(file); err != nil {
		checkpointGroupNamespaceLease.RUnlock()
		return nil, err
	}
	return checkpointGroupNamespaceLease.RUnlock, nil
}

func acquireCheckpointGroupGenericCatalogNamespace(root *os.Root) (func(), error) {
	checkpointGroupNamespaceLease.RLock()
	if err := rejectCheckpointGroupCertificate(root); err != nil {
		checkpointGroupNamespaceLease.RUnlock()
		return nil, err
	}
	return checkpointGroupNamespaceLease.RUnlock, nil
}

func acquireCheckpointGroupRecoveryNamespace() (func(), error) {
	checkpointGroupNamespaceLease.RLock()
	return checkpointGroupNamespaceLease.RUnlock, nil
}

// NewCheckpointGroup creates format 0 at cut zero. An existing certificate is
// never adopted from generic-recovered handles: callers must reopen it through
// OpenTablesWithCheckpointGroup so an uncertified marker suffix cannot be
// folded before the certificate is consulted. Format 0 is created only when
// every member is logically empty and txn.vtm is at its clean zero-base
// baseline; this is the crash-safe first-activation seam.
func NewCheckpointGroup(
	log *TxnLog,
	members []NamedTable,
	options CheckpointGroupOptions,
) (*CheckpointGroup, error) {
	return newCheckpointGroup(log, members, options, nil)
}

// NewSeededCheckpointGroup creates format 0 at certified cut zero around clean,
// already durable imported images. The named seed member itself must be empty;
// every other fixed member is covered by an exact generation witness and may
// already contain durable rows. The seed's exact state envelope is committed to
// the initial certificate, but is not written until Seed publishes it through
// the exclusively attached group.
func NewSeededCheckpointGroup(
	log *TxnLog,
	members []NamedTable,
	seed CheckpointGroupSeed,
	options CheckpointGroupOptions,
) (*CheckpointGroup, error) {
	return newCheckpointGroup(log, members, options, &seed)
}

func newCheckpointGroup(
	log *TxnLog,
	members []NamedTable,
	options CheckpointGroupOptions,
	seed *CheckpointGroupSeed,
) (*CheckpointGroup, error) {
	options, err := options.normalized()
	if err != nil {
		return nil, err
	}
	if options.WALBacked {
		return newWALBackedCheckpointGroup(log, members, options, seed)
	}
	ordered, err := checkpointGroupMembers(members)
	if err != nil {
		return nil, err
	}
	if log == nil {
		return nil, fmt.Errorf("%w: nil transaction log", ErrCheckpointGroupOwned)
	}
	if err := log.ValidateTables(members); err != nil {
		return nil, err
	}
	var seedApplied uint64
	var seedState, seedMember [sha256.Size]byte
	if seed != nil {
		seedApplied, seedState, seedMember, err = checkpointGroupSeedProfile(*seed)
		if err != nil {
			return nil, err
		}
		var seedTable *Table
		for _, member := range ordered {
			if member.name == seed.Member && member.nameDigest == seedMember {
				seedTable = member.collection
			}
		}
		if seedTable == nil {
			return nil, fmt.Errorf("%w: seed member is outside fixed membership", ErrCheckpointGroupOwned)
		}
		if len(seed.Images) != len(ordered)-1 && len(seed.Images) != len(ordered) {
			return nil, fmt.Errorf("%w: imported image witness count", ErrCheckpointGroupSeedChanged)
		}
		for i, image := range seed.Images {
			if image.Table == nil || image.Generation == 0 {
				return nil, fmt.Errorf("%w: invalid imported image witness", ErrCheckpointGroupSeedChanged)
			}
			owned := false
			for _, member := range ordered {
				if member.collection == image.Table {
					owned = true
					break
				}
			}
			if !owned {
				return nil, fmt.Errorf("%w: imported image witness is outside fixed membership", ErrCheckpointGroupSeedChanged)
			}
			for prior := range i {
				if seed.Images[prior].Table == image.Table {
					return nil, fmt.Errorf("%w: duplicate imported image witness", ErrCheckpointGroupSeedChanged)
				}
			}
		}
		// Staging uses ordinary single-table journaled writes. Fold only a
		// member that actually carries such a suffix before fixed-group
		// activation; already-clean images incur no redundant Flush or scan.
		for _, member := range ordered {
			member.collection.writer.Lock()
			pending := member.collection.journal == nil || member.collection.journal.Cursor() != 0
			member.collection.writer.Unlock()
			if pending {
				if err := member.collection.Flush(); err != nil {
					return nil, err
				}
			}
		}
	}
	if checkpointGroupAfterInitialValidationHook != nil {
		checkpointGroupAfterInitialValidationHook()
	}
	checkpointGroupNamespaceLease.Lock()
	defer checkpointGroupNamespaceLease.Unlock()
	// Marker mint is a namespace mutation too. Keep it behind the same writer
	// lease as the directory scan and fixed-name certificate publication so a
	// generic recovery admitted on an absent certificate must finish (including
	// mint-residue removal) before activation can create txn.vtm.
	if err := log.EnsureMinted(); err != nil {
		return nil, err
	}

	log.commitMu.Lock()
	defer log.commitMu.Unlock()
	if log.checkpointGroup != nil || log.checkpointGroupRetired {
		return nil, ErrCheckpointGroupOwned
	}
	// Validate again under the commit fence and atomically claim the complete
	// registered catalog. The preliminary proof is only an early diagnostic: an
	// AdoptTable racing between it and this lock must not leave a generic
	// nonmember handle beside a newly published fixed-membership certificate.
	if err := log.validateTablesLocked(members); err != nil {
		return nil, err
	}
	if log.marker == nil {
		return nil, fmt.Errorf("%w: transaction marker is not open", ErrCheckpointGroupCorrupt)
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
	if seed != nil {
		for _, image := range seed.Images {
			if image.Table.Generation() != image.Generation {
				return nil, ErrCheckpointGroupSeedChanged
			}
		}
	}
	if err := claimCheckpointGroupCatalogLocked(log, ordered); err != nil {
		return nil, err
	}
	if checkpointGroupAfterDirectoryMembershipHook != nil {
		checkpointGroupAfterDirectoryMembershipHook()
	}
	file, _, openErr := openCheckpointGroupCertificate(log)
	if openErr == nil {
		cause := ErrCheckpointGroupRecoveryRequired
		terminalFenceCheckpointGroupActivationLocked(log, order, cause)
		return nil, errors.Join(cause, file.Close())
	}
	if !errors.Is(openErr, os.ErrNotExist) {
		// A malformed, inaccessible, or otherwise uncertain fixed-name entry is
		// still a persistent ownership claim. Returning mutable generic handles
		// here would recreate the same post-publication escape as a failed
		// directory Sync.
		terminalFenceCheckpointGroupActivationLocked(log, order, openErr)
		return nil, openErr
	}
	published := false
	decisions, scanErr := rescanTxnLogMarker(log)
	if scanErr != nil {
		return nil, scanErr
	}
	if decisions.MaxTxnID() != 0 || log.marker.Cursor() != 0 ||
		log.marker.Header().BaseSequence != 0 {
		return nil, fmt.Errorf("%w: missing certificate beside a non-empty marker", ErrCheckpointGroupCorrupt)
	}
	witnessed := make(map[*Table]struct{}, len(ordered))
	if seed != nil {
		for _, image := range seed.Images {
			witnessed[image.Table] = struct{}{}
		}
	}
	for _, member := range ordered {
		if member.collection.journal == nil || member.collection.journal.Cursor() != 0 {
			return nil, fmt.Errorf("%w: missing certificate beside live member journal %q", ErrCheckpointGroupCorrupt, member.name)
		}
		if _, imported := witnessed[member.collection]; !imported {
			if member.collection.Len() != 0 {
				return nil, fmt.Errorf("%w: missing certificate beside non-empty member %q", ErrCheckpointGroupCorrupt, member.name)
			}
		}
	}
	holds, holdsErr := directoryHoldsAnyConditional(log.root)
	if holdsErr != nil {
		return nil, holdsErr
	}
	if holds {
		return nil, fmt.Errorf(
			"%w: activation directory contains an unowned conditional journal",
			ErrCheckpointGroupCorrupt,
		)
	}
	certificate := checkpointGroupCertificate{
		sequence: 1, markerID: log.marker.Header().MarkerID,
		markerEpoch: log.marker.Header().Epoch, members: ordered,
		seedApplied: seedApplied, seedState: seedState, seedMember: seedMember,
	}
	file, published, openErr = createCheckpointGroupCertificate(log, certificate)
	if openErr != nil {
		if published {
			// The canonical name is already visible. Settle the exact published
			// certificate in place so an outcome-unknown directory barrier does
			// not strand otherwise healthy activation handles.
			settleErr := syncTxnLogDirectory(log.root)
			var recovered checkpointGroupCertificate
			if settleErr == nil {
				file, recovered, settleErr = openCheckpointGroupCertificate(log)
			}
			if settleErr == nil && recovered.sequence == certificate.sequence &&
				equalCheckpointGroupCertificateBody(recovered, certificate) {
				certificate = recovered
				openErr = nil
			} else {
				if file != nil {
					settleErr = errors.Join(settleErr, file.Close())
					file = nil
				}
				terminalFenceCheckpointGroupActivationLocked(log, order, errors.Join(openErr, settleErr))
				return nil, errors.Join(openErr, settleErr)
			}
		} else {
			return nil, openErr
		}
	}
	group, err := checkpointGroupFromCertificateLocked(
		log, file, certificate, ordered, options,
	)
	if err != nil {
		terminalFenceCheckpointGroupActivationLocked(log, order, err)
		return nil, errors.Join(err, file.Close())
	}
	if err := group.validateRecoveredMembersLocked(true); err != nil {
		terminalFenceCheckpointGroupActivationLocked(log, order, err)
		return nil, errors.Join(err, file.Close())
	}
	for _, collection := range order {
		collection.checkpointGroup.Store(group)
	}
	log.checkpointGroup = group
	group.enableBufferedJournalWritesLocked()
	group.pinAdaptiveJournalsLocked()
	return group, nil
}

// claimCheckpointGroupCatalogLocked turns an empty/subset registration into
// the exact fixed membership while commitMu excludes Adopt/Detach/commit. A
// pre-existing extra registration is a definite pre-publication refusal; it is
// intentionally not terminally fenced because no certificate exists yet.
func claimCheckpointGroupCatalogLocked(
	log *TxnLog, members []checkpointGroupMember,
) error {
	if log == nil {
		return ErrCheckpointGroupCorrupt
	}
	memberSet := make(map[*Table]struct{}, len(members))
	for _, member := range members {
		memberSet[member.collection] = struct{}{}
	}
	log.regMu.Lock()
	for registered := range log.registered {
		if _, ok := memberSet[registered]; !ok {
			log.regMu.Unlock()
			return fmt.Errorf(
				"%w: registered table outside fixed checkpoint membership",
				ErrTxnTable,
			)
		}
	}
	for _, member := range members {
		if _, ok := log.registered[member.collection]; ok {
			continue
		}
		log.registered[member.collection] = struct{}{}
		log.collections = append(log.collections, member.collection)
	}
	log.regMu.Unlock()

	return validateCheckpointGroupDirectoryMembership(log, members)
}

// validateCheckpointGroupDirectoryMembership rejects discovered engine files
// outside the fixed set at activation and recovery. The persistent certificate
// fences the whole physical directory on generic reopen, so it must not strand
// an already-open unregistered page file outside its membership.
func validateCheckpointGroupDirectoryMembership(
	log *TxnLog, members []checkpointGroupMember,
) error {
	allowed := make(map[string]struct{}, len(members)*2)
	optional := make(map[string]struct{}, len(members))
	for _, member := range members {
		primary := filepath.Base(member.collection.file.Name())
		allowed[primary] = struct{}{}
		if member.collection.journalEnabled() {
			allowed[filepath.Base(RecoveryJournalPath(member.collection.file.Name()))] = struct{}{}
		} else if member.journalID != ([16]byte{}) || member.collection.options.SealedRecoveryJournalBytes != 0 {
			optional[filepath.Base(RecoveryJournalPath(member.collection.file.Name()))] = struct{}{}
		}
	}
	entries, err := fs.ReadDir(log.root.FS(), ".")
	if err != nil {
		return err
	}
	seen := make(map[string]struct{}, len(allowed))
	for _, entry := range entries {
		name := entry.Name()
		if _, ok := allowed[name]; ok {
			info, infoErr := entry.Info()
			if infoErr != nil {
				return infoErr
			}
			if !info.Mode().IsRegular() {
				return fmt.Errorf("%w: checkpoint member entry %q is not regular", ErrTxnTable, name)
			}
			seen[name] = struct{}{}
			continue
		}
		if _, ok := optional[name]; ok {
			info, infoErr := entry.Info()
			if infoErr != nil {
				return infoErr
			}
			if !info.Mode().IsRegular() {
				return fmt.Errorf("%w: checkpoint member entry %q is not regular", ErrTxnTable, name)
			}
			continue
		}
		lower := strings.ToLower(name)
		if strings.HasSuffix(lower, tablename.PrimarySuffix) ||
			strings.HasSuffix(lower, tablename.JournalSuffix) {
			return fmt.Errorf(
				"%w: unowned table entry %q outside fixed checkpoint membership",
				ErrTxnTable, name,
			)
		}
		info, infoErr := entry.Info()
		if infoErr != nil {
			return infoErr
		}
		if !info.Mode().IsRegular() || name == txnMarkerFilename ||
			name == checkpointGroupFilename || name == ExactRootVectorFilename {
			continue
		}
		candidate, openErr := log.root.OpenFile(name, os.O_RDONLY, 0)
		if openErr != nil {
			return openErr
		}
		_, discoverErr := storeio.DiscoverMutableInlineBootstrap(candidate)
		closeErr := candidate.Close()
		if closeErr != nil {
			return closeErr
		}
		if discoverErr == nil || errors.Is(discoverErr, storeio.ErrSuperblockConflict) {
			return fmt.Errorf(
				"%w: unowned format-0 table %q outside fixed checkpoint membership",
				ErrTxnTable, name,
			)
		}
	}
	if len(seen) != len(allowed) {
		return fmt.Errorf("%w: fixed checkpoint member entry is missing", ErrTxnTable)
	}
	return nil
}

// terminalFenceCheckpointGroupActivationLocked is used only after the fixed
// certificate may have become visible. commitMu and every member writer are
// held, so waiters can observe only the pre-publication generic state or this
// permanent retired state—never mutable handles beside an uncertain cert.
func terminalFenceCheckpointGroupActivationLocked(
	log *TxnLog, order []*Table, cause error,
) {
	for _, collection := range order {
		collection.checkpointGroupRetired.Store(true)
		collection.checkpointGroup.Store(nil)
	}
	log.checkpointGroupRetired = true
	log.checkpointGroup = nil
	if cause != nil && log.poison == nil {
		log.poison = cause
	}
}

func checkpointGroupMembers(members []NamedTable) ([]checkpointGroupMember, error) {
	return checkpointGroupMembersForMode(members, false)
}

func checkpointGroupFromCertificateLocked(
	log *TxnLog,
	file *os.File,
	certificate checkpointGroupCertificate,
	members []checkpointGroupMember,
	options CheckpointGroupOptions,
) (*CheckpointGroup, error) {
	if log == nil || log.marker == nil || file == nil {
		return nil, ErrCheckpointGroupCorrupt
	}
	if err := validateCheckpointGroupCertificate(certificate, log.marker.Header(), members); err != nil {
		return nil, err
	}
	info, err := file.Stat()
	if err != nil {
		return nil, err
	}
	byName := make(map[string]*Table, len(members))
	for _, member := range members {
		byName[member.name] = member.collection
	}
	group := &CheckpointGroup{
		log: log, members: members, namedMembers: checkpointNamedMembers(members),
		byName: byName, opts: options,
		file: file, fileInfo: info, sequence: certificate.sequence,
		txnBase: certificate.txnBase, markerEpoch: certificate.markerEpoch,
		markerID: certificate.markerID, txn: certificate.txnHighWater,
		applied: certificate.applied, maxApplySpan: certificate.maxApplySpan,
		maxSpanTxn: certificate.maxSpanTxn, maxSpanFirst: certificate.maxSpanFirst,
		maxSpanLast:      certificate.maxSpanLast,
		certMaxApplySpan: certificate.maxApplySpan,
		certMaxSpanTxn:   certificate.maxSpanTxn, certMaxSpanFirst: certificate.maxSpanFirst,
		certMaxSpanLast: certificate.maxSpanLast,
		seedApplied:     certificate.seedApplied, seedState: certificate.seedState,
		seedMember:          certificate.seedMember,
		retentionApplied:    certificate.retentionApplied,
		retentionCommitment: certificate.retentionCommitment,
	}
	group.certApplied.Store(certificate.applied)
	group.certTxn.Store(certificate.txnHighWater)
	group.foldedTxn.Store(certificate.txnHighWater)
	group.visibleApplied.Store(certificate.applied)
	group.visibleTxn.Store(certificate.txnHighWater)
	if certificate.txnHighWater == math.MaxUint64 {
		// An empty marker anchored at the terminal transaction has no record
		// whose ID can seed generic marker recovery. Preserve the checkpoint
		// certificate's exhausted durable counter instead of wrapping to one.
		log.nextTxnID = math.MaxUint64
	}
	return group, nil
}

func (g *CheckpointGroup) attachLocked() error {
	if g == nil || g.log == nil || g.log.marker == nil ||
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
	g.enableBufferedJournalWritesLocked()
	g.pinAdaptiveJournalsLocked()
	return nil
}

func (g *CheckpointGroup) pinAdaptiveJournalsLocked() {
	if g == nil || g.walBacked {
		return
	}
	for _, member := range g.members {
		pinCheckpointGroupAdaptiveJournalLocked(member.collection)
	}
}

// pinCheckpointGroupAdaptiveJournalLocked promotes a journal-backed checkpoint
// group member's adaptive recovery journal to its fixed nominal MaxCapacity on
// disk during group activation/attachment (while writer is held). Journal-backed
// checkpoint groups amortize unsynced kind-4 conditional appends across their
// full nominal window and must neither issue mid-apply GrowCapacity header
// syncs without a group checkpoint nor shrink/re-grow across clean reopens.
func pinCheckpointGroupAdaptiveJournalLocked(c *Table) {
	if c == nil || c.journal == nil {
		return
	}
	header := c.journal.Header()
	if !header.AdaptiveCapacity || header.RecycleCount == math.MaxUint64 {
		return
	}
	_ = c.journal.PromoteAdaptiveToFixedCapacity(c.journalPowerSafe)
}

func (g *CheckpointGroup) enableBufferedJournalWritesLocked() {
	if g == nil {
		return
	}
	for _, member := range g.members {
		if member.collection != nil && member.collection.journal != nil {
			_ = member.collection.journal.SetBufferedWrites(g.opts.BufferedJournalWrites)
		}
	}
	if g.log != nil && g.log.marker != nil {
		_ = g.log.marker.SetBufferedWrites(g.opts.BufferedJournalWrites)
	}
}

func (g *CheckpointGroup) validateRecoveredMembersLocked(requireEmptyJournal bool) error {
	if g == nil || g.log == nil || g.log.marker == nil {
		return ErrCheckpointGroupCorrupt
	}
	header := g.log.marker.Header()
	if header.MarkerID != g.markerID {
		return fmt.Errorf("%w: marker identity", ErrCheckpointGroupCorrupt)
	}
	if header.Epoch != g.markerEpoch {
		// The only accepted mismatch is the crash interval after an empty marker
		// recycle and before the same-cut certificate rewrite.
		if header.Epoch != g.markerEpoch+1 || g.log.marker.Cursor() != 0 {
			return fmt.Errorf("%w: marker epoch", ErrCheckpointGroupCorrupt)
		}
		for _, member := range g.members {
			if member.collection.journal == nil || member.collection.journal.Cursor() != 0 {
				return fmt.Errorf("%w: marker rollover with a live journal", ErrCheckpointGroupCorrupt)
			}
		}
		g.markerEpoch = header.Epoch
		g.txnBase = g.txn
	}
	if requireEmptyJournal {
		for _, member := range g.members {
			if member.collection.journal == nil || member.collection.journal.Cursor() != 0 {
				return fmt.Errorf("%w: member %q was not recovered", ErrCheckpointGroupCorrupt, member.name)
			}
		}
	}
	return nil
}
