package durable

import (
	"errors"
	"fmt"
	"math"
	"os"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibekit/bytemap"
)

// checkpointGroupBeforeMemberReplayHook is a deterministic package-test seam
// after every deferred member is open and authenticated but before phase-one
// terminal-budget qualification. Production leaves it nil.
var checkpointGroupBeforeMemberReplayHook func([]*Table)

// checkpointGroupBeforeMarkerRecoveryRecycleHook is a package-test seam after
// member cleanup and before the recovery-authorized marker header transition.
var checkpointGroupBeforeMarkerRecoveryRecycleHook func(*storeio.TxnMarker)

// OpenTablesWithCheckpointGroup is the format-0 recovery entry point for
// a fixed replicated catalog. names is parallel to requests and is the exact
// fixed group membership. Recovery accepts only the certificate's transaction
// high-water and applied cut: conditionals at or below the high-water commit;
// every later conditional is presumed aborted and folded away. The returned
// tables are attached exclusively before they become reachable.
//
// A missing certificate returns ErrCheckpointGroupMissing without opening or
// replaying a table. First activation can then use
// OpenTablesWithTransactions followed by NewCheckpointGroup, which only
// creates format 0 beside an empty member set and empty marker.
func OpenTablesWithCheckpointGroup(
	dir string,
	txnOptions TxnLogOptions,
	requests []TransactionTableOpen,
	names []string,
	options CheckpointGroupOptions,
) ([]*Table, *TxnLog, *CheckpointGroup, error) {
	return openTablesWithCheckpointGroup(
		dir, txnOptions, requests, names, "", false, options, nil,
	)
}

// OpenTablesWithCheckpointMembershipTransition is the catalog-authorized
// recovery entry point for a prepared membership replacement. The ordinary
// opener never selects a staged target. This call selects it only when the
// supplied receipt, authorization, opened target files, and current source
// checkpoint all match the durable two-slot transition certificate exactly.
func OpenTablesWithCheckpointMembershipTransition(
	dir string,
	txnOptions TxnLogOptions,
	requests []TransactionTableOpen,
	names []string,
	witness CheckpointMembershipWitness,
	authorization [32]byte,
	options CheckpointGroupOptions,
) ([]*Table, *TxnLog, *CheckpointGroup, error) {
	authority := checkpointMembershipRecoveryAuthority{
		witness: witness, authorization: authorization,
	}
	return openTablesWithCheckpointGroup(
		dir, txnOptions, requests, names, "", false, options, &authority,
	)
}

// OpenTablesWithSeededCheckpointGroup is the explicit crash-recovery
// entry point for child-image activation. Only when the certificate is absent
// may seedMember be empty while another exact fixed member is non-empty; the
// marker and every journal must still be clean. No table is replayed in
// that interval, and the returned ErrCheckpointGroupMissing remains the
// caller's non-serving seed-pending signal.
func OpenTablesWithSeededCheckpointGroup(
	dir string,
	txnOptions TxnLogOptions,
	requests []TransactionTableOpen,
	names []string,
	seedMember string,
	options CheckpointGroupOptions,
) ([]*Table, *TxnLog, *CheckpointGroup, error) {
	if seedMember == "" {
		return nil, nil, nil, fmt.Errorf("%w: empty seed member", ErrTxnTable)
	}
	return openTablesWithCheckpointGroup(
		dir, txnOptions, requests, names, seedMember, false, options, nil,
	)
}

// OpenTablesWithSnapshotCheckpointGroup is the non-serving recovery
// boundary for a streamed snapshot, which can already contain hidden rows
// before its seed certificate is created. Without a certificate, standalone
// snapshot writes may remain in member journals; the marker must be empty and
// conditional transaction records are forbidden.
// An existing certificate must describe a seeded image, and is checked before
// recovery can mutate any member or checkpoint. The caller must authenticate
// the complete artifact and cursor before granting serving authority.
func OpenTablesWithSnapshotCheckpointGroup(
	dir string,
	txnOptions TxnLogOptions,
	requests []TransactionTableOpen,
	names []string,
	seedMember string,
	options CheckpointGroupOptions,
) ([]*Table, *TxnLog, *CheckpointGroup, error) {
	if seedMember == "" {
		return nil, nil, nil, fmt.Errorf("%w: empty snapshot seed member", ErrTxnTable)
	}
	return openTablesWithCheckpointGroup(
		dir, txnOptions, requests, names, seedMember, true, options, nil,
	)
}

func openTablesWithCheckpointGroup(
	dir string,
	txnOptions TxnLogOptions,
	requests []TransactionTableOpen,
	names []string,
	seedPendingMember string,
	snapshotTarget bool,
	options CheckpointGroupOptions,
	membershipAuthority *checkpointMembershipRecoveryAuthority,
) ([]*Table, *TxnLog, *CheckpointGroup, error) {
	if options.WALBacked {
		if seedPendingMember != "" || snapshotTarget || membershipAuthority != nil {
			return nil, nil, nil, fmt.Errorf(
				"%w: seeded or membership-transition recovery is not supported for WAL-backed checkpoint groups",
				ErrCheckpointGroupSequence,
			)
		}
		return OpenTablesWithWALBackedCheckpointGroup(
			dir, txnOptions, requests, names, options,
		)
	}
	if len(requests) != len(names) || len(requests) == 0 ||
		len(requests) > checkpointGroupMaxMembers {
		return nil, nil, nil, fmt.Errorf(
			"%w: checkpoint request/name membership", ErrTxnTable,
		)
	}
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
	// Serialize the missing-certificate inspection (which may remove a marker
	// mint residue) with first activation. With a certificate present this also
	// keeps generic namespace entry points from interleaving while the fixed
	// membership is authenticated and attached.
	releaseNamespace, err := acquireCheckpointGroupRecoveryNamespace()
	if err != nil {
		return nil, nil, nil, errors.Join(err, log.Close())
	}
	namespaceReleased := false
	defer func() {
		if !namespaceReleased {
			releaseNamespace()
		}
	}()
	certificateFile, certificate, err := log.openCheckpointGroupCertificate(os.O_RDWR)
	if errors.Is(err, os.ErrNotExist) {
		if seedPendingMember == "" && !snapshotTarget {
			if _, rvErr := log.root.Lstat(ExactRootVectorFilename); rvErr == nil {
				releaseNamespace()
				namespaceReleased = true
				_ = log.Close()
				walOpts := options
				walOpts.WALBacked = true
				walOpts.WALBackedAdoptExisting = true
				return openTablesWithWALBackedCheckpointGroupWithMembership(
					dir, txnOptions, requests, names, walOpts, membershipAuthority,
				)
			}
		}
		if cleanErr := log.validateMissingCheckpointGroupActivation(requests, names, seedPendingMember, snapshotTarget); cleanErr != nil {
			return nil, nil, nil, errors.Join(cleanErr, log.Close())
		}
		return nil, nil, nil, ErrCheckpointGroupMissing
	}
	if err != nil {
		return nil, nil, nil, errors.Join(err, log.Close())
	}
	if snapshotTarget && certificate.seedApplied <= 1 {
		return nil, nil, nil, errors.Join(
			ErrCheckpointGroupSeedChanged, certificateFile.Close(), log.Close(),
		)
	}
	state, err := prepareCheckpointGroupRecovery(dir, txnOptions, requests, log, certificateFile, certificate)
	if err != nil {
		return nil, nil, nil, err
	}
	recovery := state.recovery
	abort := func(collections []*Table, cause error) (
		[]*Table, *TxnLog, *CheckpointGroup, error,
	) {
		cleanup := errors.Join(certificateFile.Close(), closeTablesReverse(collections))
		if recovery.log != nil {
			cleanup = errors.Join(cleanup, recovery.log.Close())
			recovery.log = nil
		}
		return nil, nil, nil, errors.Join(cause, cleanup)
	}
	if recovery.log == nil {
		return abort(nil, fmt.Errorf(
			"%w: checkpoint recovery has no transaction-log owner", ErrCheckpointGroupCorrupt,
		))
	}

	collections, err := openDeferredCheckpointMembers(requests, recovery.decisions)
	if err != nil {
		return abort(collections, err)
	}
	members, err := orderedCheckpointMembersValidated(recovery.log, collections, names, options)
	if err != nil {
		return abort(collections, err)
	}
	if err := validateCheckpointGroupCertificateMembers(certificate, members); err != nil {
		if membershipAuthority == nil {
			return abort(collections, fmt.Errorf("validate selected checkpoint certificate members: %w", err))
		}
		certificate, err = recovery.log.selectCheckpointMembershipForRecovery(certificateFile, certificate, members, *membershipAuthority)
		if err != nil {
			return abort(collections, err)
		}
	} else if membershipAuthority != nil {
		if err := recovery.log.validateSelectedCheckpointMembership(certificate, members, *membershipAuthority); err != nil {
			return abort(collections, err)
		}
	}
	if checkpointGroupBeforeMemberReplayHook != nil {
		checkpointGroupBeforeMemberReplayHook(collections)
	}
	if err := replayOrVerifyCheckpointMembers(state, collections, members, certificate); err != nil {
		return abort(collections, err)
	}
	group, err := finalizeCheckpointGroupOpen(state, certificateFile, certificate, members, options)
	if err != nil {
		return abort(collections, err)
	}
	log = recovery.log
	recovery.log = nil
	return collections, log, group, nil
}

type checkpointGroupOpenState struct {
	recovery             *databaseTxnRecovery
	header               storeio.TxnMarkerHeader
	markerRepair         bool
	transitionalRollover bool
	alignedTerminal      bool
}

func closeTablesReverse(collections []*Table) error {
	var cleanup error
	for i := len(collections) - 1; i >= 0; i-- {
		if collections[i] != nil {
			cleanup = errors.Join(cleanup, collections[i].closeResources())
		}
	}
	return cleanup
}

func checkDuplicateStoreID(seen map[[16]byte]int, i int, collection *Table) error {
	if previous, duplicate := seen[collection.storeID]; duplicate {
		return fmt.Errorf(
			"%w: requests %d and %d have duplicate StoreID %x",
			ErrTxnTable, previous, i, collection.storeID,
		)
	}
	seen[collection.storeID] = i
	return nil
}

// orderedCheckpointMembersValidated builds the ordered member list and proves
// the exact catalog-selected namespace before any transition-aware open can
// publish durable authority.
func orderedCheckpointMembersValidated(
	log *TxnLog,
	collections []*Table,
	names []string,
	options CheckpointGroupOptions,
) ([]checkpointGroupMember, error) {
	named := make([]NamedTable, len(collections))
	for i := range collections {
		named[i] = NamedTable{Name: names[i], Table: collections[i]}
	}
	members, err := options.orderedMembers(named)
	if err != nil {
		return nil, err
	}
	if err := log.validateCheckpointGroupDirectoryMembership(members); err != nil {
		return nil, fmt.Errorf("validate checkpoint directory membership: %w", err)
	}
	return members, nil
}

func prepareCheckpointGroupRecovery(
	dir string,
	txnOptions TxnLogOptions,
	requests []TransactionTableOpen,
	log *TxnLog,
	certificateFile *os.File,
	certificate checkpointGroupCertificate,
) (checkpointGroupOpenState, error) {
	recovery, err := log.loadDatabaseTxnRecovery(requests)
	if err != nil {
		if !checkpointGroupMarkerRepairable(err) {
			return checkpointGroupOpenState{}, errors.Join(err, certificateFile.Close())
		}
		// Generic recovery deliberately fails closed when conditionals outlive a
		// missing/torn marker. Format 0 has stronger authority: its certificate
		// binds the resolver, so reopen may replace the implementation log after
		// the complete fixed membership has been opened and folded.
		log, err = newTxnLogDirectory(dir, txnOptions)
		if err != nil {
			return checkpointGroupOpenState{}, errors.Join(err, certificateFile.Close())
		}
		recovery = &databaseTxnRecovery{dir: log.dir, log: log, absent: true}
	}
	st := checkpointGroupOpenState{
		recovery:     recovery,
		markerRepair: recovery.absent || recovery.log.marker == nil || recovery.decisions == nil,
	}
	if !st.markerRepair {
		st.header = recovery.log.marker.Header()
		sameMarker := certificate.markerID == st.header.MarkerID
		sameEpoch := certificate.markerEpoch == st.header.Epoch
		st.transitionalRollover = sameMarker && certificate.markerEpoch != math.MaxUint64 &&
			certificate.markerEpoch+1 == st.header.Epoch
		st.markerRepair = !sameMarker || (!sameEpoch && !st.transitionalRollover)
	}
	fail := func(cause error) (checkpointGroupOpenState, error) {
		return checkpointGroupOpenState{}, errors.Join(cause, certificateFile.Close(), recovery.log.Close())
	}
	// Repair and a completed-but-uncertified rollover both require a certificate
	// successor. Repair also needs nonzero marker-epoch and transaction-anchor
	// successors. Qualify them before deferred member opens can replay or fold a
	// byte. An aligned terminal state is different: after member cleanup it can
	// attach read-only without changing the selected certificate or marker.
	if st.markerRepair &&
		(certificate.sequence == math.MaxUint64 ||
			certificate.markerEpoch == math.MaxUint64 ||
			certificate.txnHighWater == math.MaxUint64) {
		return fail(fmt.Errorf(
			"%w: marker repair exhausted certificate sequence, marker epoch, or transaction anchor",
			ErrCheckpointGroupSequence,
		))
	}
	if st.transitionalRollover && certificate.sequence == math.MaxUint64 {
		return fail(fmt.Errorf(
			"%w: transitional marker rollover exhausted certificate sequence",
			ErrCheckpointGroupSequence,
		))
	}
	if !st.markerRepair {
		if err := validateCheckpointMarkerLineage(certificate, st.header); err != nil {
			return fail(err)
		}
	}
	st.alignedTerminal = !st.markerRepair && !st.transitionalRollover &&
		(certificate.sequence == math.MaxUint64 ||
			certificate.txnHighWater >= math.MaxUint64-1 ||
			st.header.Epoch == math.MaxUint64 ||
			st.header.RecycleCount == math.MaxUint64 ||
			recovery.log.marker.NextSequence() == 0)
	return st, nil
}

func openDeferredCheckpointMembers(
	requests []TransactionTableOpen,
	decisions *storeio.TxnDecisions,
) ([]*Table, error) {
	collections := make([]*Table, len(requests))
	seenStores := make(map[[16]byte]int, len(requests))
	for i := range requests {
		collection, openErr := openTable(
			requests[i].File, requests[i].Options,
			collectionOpenConfig{
				deferJournalReplay:      true,
				decisions:               decisions,
				checkpointGroupRecovery: true,
			},
		)
		if openErr != nil {
			return collections[:i], openErr
		}
		collections[i] = collection
		if err := checkDuplicateStoreID(seenStores, i, collection); err != nil {
			return collections[:i+1], err
		}
	}
	return collections, nil
}

func replayOrVerifyCheckpointMembers(
	state checkpointGroupOpenState,
	collections []*Table,
	members []checkpointGroupMember,
	certificate checkpointGroupCertificate,
) error {
	recovery := state.recovery
	// Deferred member opens have not replayed or folded a journal. A clean
	// recycle-count-terminal journal is a valid read-only endpoint, and a final
	// DCSN-Max append must remain certifiable/foldable. Refuse only when a member
	// with no recycle successor actually needs replay or a base-generation fold,
	// before phase two can publish any recovered root or recycle an earlier member.
	for _, collection := range collections {
		if collection == nil || collection.journal == nil {
			return ErrCheckpointGroupCorrupt
		}
		header := collection.journal.Header()
		needsRecycle := collection.journal.Cursor() != 0 ||
			collection.journal.BaseGeneration() < collection.committer.DurableGeneration()
		if header.RecycleCount == math.MaxUint64 && needsRecycle {
			return ErrCheckpointGroupSequence
		}
	}
	if state.transitionalRollover {
		if recovery.log.marker.Cursor() != 0 {
			return fmt.Errorf("%w: non-empty transitional marker", ErrCheckpointGroupCorrupt)
		}
		for _, collection := range collections {
			if collection.journal == nil || collection.journal.Cursor() != 0 {
				return fmt.Errorf("%w: transitional marker with live journal", ErrCheckpointGroupCorrupt)
			}
		}
	} else {
		if !state.markerRepair {
			if err := validateCheckpointMarkerRecords(
				recovery.decisions, certificate.txnBase, members,
			); err != nil {
				return err
			}
			if err := validateCheckpointCommittedTargets(
				recovery.decisions, collections, certificate.txnHighWater,
			); err != nil {
				return err
			}
		}
		if err := recovery.replayCheckpointGroupMembers(collections, certificate); err != nil {
			return err
		}
	}
	for _, collection := range collections {
		if collection.journal == nil || collection.journal.Cursor() != 0 {
			return fmt.Errorf("%w: recovery left a live member journal", ErrCheckpointGroupCorrupt)
		}
		recovery.log.registerTable(collection)
	}
	return nil
}

func finalizeCheckpointGroupOpen(
	state checkpointGroupOpenState,
	certificateFile *os.File,
	certificate checkpointGroupCertificate,
	members []checkpointGroupMember,
	options CheckpointGroupOptions,
) (*CheckpointGroup, error) {
	recovery := state.recovery
	markerRepaired := false
	if state.markerRepair {
		if err := recovery.log.replaceCheckpointGroupMarker(
			storeio.TxnMarkerRecoveryAnchor{
				MarkerID:     certificate.markerID,
				Epoch:        certificate.markerEpoch + 1,
				BaseSequence: certificate.txnHighWater,
			},
		); err != nil {
			return nil, err
		}
		header := recovery.log.marker.Header()
		certificate.sequence++
		certificate.markerID = header.MarkerID
		certificate.markerEpoch = header.Epoch
		certificate.txnBase = certificate.txnHighWater
		markerRepaired = true
	}
	group, err := recovery.log.checkpointGroupFromCertificateLocked(certificateFile, certificate, members, options)
	if err == nil {
		err = group.validateRecoveredMembersLocked(true)
	}
	if err != nil {
		return nil, err
	}
	// Recovery has now folded every certified prepare and discarded every later
	// member suffix. An aligned terminal owner retains its authenticated marker
	// prefix and attaches read-only, so repeated opens need no impossible counter
	// successor and issue no marker or certificate write. Other aligned owners
	// start from a clean implementation-log epoch. A crash after Recycle's marker
	// fence but before the same-cut certificate rewrite re-enters
	// transitionalRollover.
	switch {
	case markerRepaired:
		recovery.log.commitMu.Lock()
		err = group.writeCertificateLocked(group.certificateLocked())
		recovery.log.commitMu.Unlock()
	case state.transitionalRollover:
		recovery.log.commitMu.Lock()
		group.sequence++
		err = group.writeCertificateLocked(group.certificateLocked())
		recovery.log.commitMu.Unlock()
	case state.alignedTerminal:
		// Member cleanup above made the certificate cut self-contained. Retain the
		// selected terminal marker/certificate pair exactly for idempotent reopen.
	default:
		if checkpointGroupBeforeMarkerRecoveryRecycleHook != nil {
			checkpointGroupBeforeMarkerRecoveryRecycleHook(recovery.log.marker)
		}
		err = group.recycleMarkerRecoveryLocked()
	}
	if err != nil {
		return nil, err
	}
	recovery.log.commitMu.Lock()
	err = group.attachLocked()
	recovery.log.commitMu.Unlock()
	if err != nil {
		return nil, err
	}
	return group, nil
}

// validateMissingCheckpointGroupActivation distinguishes the one legitimate
// missing-certificate states from loss of an already-active certificate. SQL
// publishes empty fixed target files before creating format 0. Snapshot staging
// may additionally contain standalone writes, but never transactions. Validate
// that distinction before generic recovery can fold any journal records.
func (l *TxnLog) validateMissingCheckpointGroupActivation(
	requests []TransactionTableOpen,
	names []string,
	seedPendingMember string,
	snapshotTarget bool,
) error {
	if len(requests) != len(names) {
		return fmt.Errorf("%w: missing-certificate membership", ErrCheckpointGroupCorrupt)
	}
	seedIndex := -1
	var seenNames bytemap.Set
	seenNames.Reserve(len(names))
	for i, name := range names {
		if name == "" {
			return fmt.Errorf("%w: empty missing-certificate member name", ErrCheckpointGroupCorrupt)
		}
		if !seenNames.AddString(name) {
			return fmt.Errorf("%w: duplicate missing-certificate member name", ErrCheckpointGroupCorrupt)
		}
		if name == seedPendingMember {
			seedIndex = i
		}
	}
	if seedPendingMember != "" && seedIndex < 0 {
		return fmt.Errorf("%w: seed member is outside missing-certificate membership", ErrCheckpointGroupCorrupt)
	}
	recovery, err := l.loadDatabaseTxnRecovery(requests)
	if err != nil {
		return fmt.Errorf("%w: missing certificate has recovery state: %w", ErrCheckpointGroupCorrupt, err)
	}
	cleanup := func(collections []*Table) error {
		result := closeTablesReverse(collections)
		if recovery.log != nil {
			result = errors.Join(result, recovery.log.Close())
			recovery.log = nil
		}
		return result
	}
	if recovery.decisions != nil &&
		(recovery.decisions.MaxTxnID() != 0 || recovery.decisions.RetirementCount() != 0) {
		return errors.Join(
			fmt.Errorf("%w: missing certificate beside a non-empty marker", ErrCheckpointGroupCorrupt),
			cleanup(nil),
		)
	}
	if recovery.log != nil && recovery.log.marker != nil && recovery.log.marker.Cursor() != 0 {
		return errors.Join(
			fmt.Errorf("%w: missing certificate beside marker records", ErrCheckpointGroupCorrupt),
			cleanup(nil),
		)
	}
	if recovery.log != nil && recovery.log.marker != nil &&
		recovery.log.marker.Header().BaseSequence != 0 {
		return errors.Join(
			fmt.Errorf("%w: missing certificate beside recycled marker base", ErrCheckpointGroupCorrupt),
			cleanup(nil),
		)
	}

	collections := make([]*Table, 0, len(requests))
	for i := range requests {
		cfg := collectionOpenConfig{
			deferJournalReplay:           true,
			checkpointGroupNamespaceHeld: true,
		}
		if recovery.absent {
			cfg.absentLog = true
		} else {
			cfg.decisions = recovery.decisions
		}
		collection, openErr := openTable(
			requests[i].File, requests[i].Options, cfg,
		)
		if openErr != nil {
			return errors.Join(
				fmt.Errorf("%w: inspect missing-certificate member: %w", ErrCheckpointGroupCorrupt, openErr),
				cleanup(collections),
			)
		}
		collections = append(collections, collection)
		if collection.journal == nil || !snapshotTarget &&
			((seedPendingMember == "" || i == seedIndex) && collection.Len() != 0 || collection.journal.Cursor() != 0) {
			return errors.Join(
				fmt.Errorf("%w: missing certificate beside non-empty member %d", ErrCheckpointGroupCorrupt, i),
				cleanup(collections),
			)
		}
		if snapshotTarget {
			if _, found := collection.journal.LastConditional(); found {
				return errors.Join(
					fmt.Errorf("%w: snapshot member %d has transactional journal state", ErrCheckpointGroupCorrupt, i),
					cleanup(collections),
				)
			}
		}
	}
	if cleanupErr := cleanup(collections); cleanupErr != nil {
		return cleanupErr
	}
	return nil
}

func checkpointGroupMarkerRepairable(err error) bool {
	return errors.Is(err, ErrTransactionLogMissing) ||
		errors.Is(err, storeio.ErrTxnMarkerNoValidHeader) ||
		errors.Is(err, storeio.ErrTxnMarkerCorrupt) ||
		errors.Is(err, storeio.ErrTxnMarkerRecord)
}

func (l *TxnLog) replaceCheckpointGroupMarker(
	anchor storeio.TxnMarkerRecoveryAnchor,
) error {
	if l == nil || l.root == nil {
		return ErrCheckpointGroupCorrupt
	}
	l.commitMu.Lock()
	defer l.commitMu.Unlock()
	holds, err := directoryHoldsAnyConditional(l.root)
	if err != nil {
		return err
	}
	if holds {
		return fmt.Errorf(
			"%w: marker replacement blocked by an unowned conditional journal",
			ErrCheckpointGroupCorrupt,
		)
	}
	if l.marker != nil {
		if err := l.marker.Close(); err != nil {
			l.marker = nil
			return err
		}
		l.marker = nil
	}
	info, err := l.root.Lstat(txnMarkerFilename)
	if err == nil {
		if !info.Mode().IsRegular() {
			return fmt.Errorf(
				"%w: transaction marker is not a regular file",
				ErrCheckpointGroupCorrupt,
			)
		}
		if err := l.root.Remove(txnMarkerFilename); err != nil {
			return err
		}
		if err := syncTxnLogDirectory(l.root); err != nil {
			return err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	marker, err := storeio.CreateTxnMarkerAtRecoveryAnchor(
		l.root, txnMarkerFilename,
		storeio.TxnMarkerOptions{
			Capacity: l.opts.Capacity, SealedCapacity: l.opts.SealedCapacity, PortableCapacity: l.opts.PortableCapacity,
		},
		anchor,
	)
	if err != nil {
		return err
	}
	l.marker = marker
	if anchor.BaseSequence == math.MaxUint64 {
		l.nextTxnID = math.MaxUint64
	} else {
		l.nextTxnID = anchor.BaseSequence + 1
	}
	l.undischarged = 0
	if databaseTxnAfterMintHook != nil {
		databaseTxnAfterMintHook(l)
	}
	return nil
}

func (recovery *databaseTxnRecovery) replayCheckpointGroupMembers(
	collections []*Table,
	certificate checkpointGroupCertificate,
) error {
	if recovery == nil {
		return ErrCheckpointGroupCorrupt
	}
	epoch := certificate.markerEpoch
	for _, collection := range collections {
		if err := collection.validateCheckpointGroupJournalRecords(certificate); err != nil {
			return err
		}
		resolver := checkpointCertificateResolver(
			certificate.markerID, certificate.markerEpoch,
			certificate.txnBase, certificate.txnHighWater,
		)
		if err := collection.preflightRecoveryJournalCertifiedPrefix(resolver, epoch); err != nil {
			return err
		}
		if err := collection.preflightCheckpointGenerationBudget(resolver); err != nil {
			return err
		}
	}
	for _, collection := range collections {
		resolver := checkpointCertificateResolver(
			certificate.markerID, certificate.markerEpoch,
			certificate.txnBase, certificate.txnHighWater,
		)
		if err := collection.replayRecoveryJournalCertifiedPrefixLocked(
			collection.committer.DurableGeneration(), resolver, epoch,
		); err != nil {
			return err
		}
	}
	return nil
}

func (c *Table) preflightCheckpointGenerationBudget(resolve recoveryJournalDecisionResolver) error {
	if c == nil || c.journal == nil {
		return ErrCheckpointGroupCorrupt
	}
	if c.journal.Cursor() == 0 {
		return nil
	}
	generation := c.Generation()
	if generation > fileLogicalCutGenerationMask {
		return ErrCheckpointGroupSequence
	}
	remaining := fileLogicalCutGenerationMask - generation
	used := uint64(0)
	return c.journal.Replay(
		c.journal.BaseGeneration(),
		func(record storeio.RecoveryRecord) error {
			if record.Kind != storeio.RecoveryRecordKindConditionalBatch {
				return fmt.Errorf(
					"%w: fixed member contains journal kind %d",
					ErrCheckpointGroupCorrupt, record.Kind,
				)
			}
			if resolve == nil {
				return ErrTableInDoubt
			}
			committed, err := resolve(
				record.Conditional.MarkerID,
				record.Conditional.MarkerEpoch,
				record.Conditional.TxnID,
				record.Generation,
			)
			if err != nil || !committed {
				return err
			}
			// A batch replay first attempts the atomic stage. If reopen-time
			// limits force or discover its bounded ErrBatchTooLarge fallback,
			// sequential recovery applies each prevalidated final entry once.
			// Every entry retains its bounded structural-retry allowance.
			required, ok := checkpointGroupSequentialRecoveryGenerationBudget(
				uint64(len(record.Entries)),
			)
			if !ok {
				return ErrCheckpointGroupSequence
			}
			if c.atomicRecoveryBatchFitsUpdate(record) {
				batch, ok := primaryBatchStageAttemptBudget(len(record.Entries))
				if !ok || uint64(batch) > math.MaxUint64-required {
					return ErrCheckpointGroupSequence
				}
				required += uint64(batch)
			}
			if used > remaining {
				return ErrCheckpointGroupSequence
			}
			if required > remaining-used {
				return ErrCheckpointGroupSequence
			}
			used += required
			return nil
		},
	)
}

func checkpointGroupSequentialRecoveryGenerationBudget(
	entries uint64,
) (uint64, bool) {
	perOperation := uint64(primaryStructuralRetryLimit + 1)
	if entries > math.MaxUint64/perOperation {
		return 0, false
	}
	return entries * perOperation, true
}

// validateCheckpointGroupJournalRecords rejects every ordinary journal kind.
// Once format 0 owns an initially empty fixed member, all later mutations use
// kind-4 conditional batches; accepting an unconditional record would allow
// data outside the authenticated certificate to enter replay.
func (c *Table) validateCheckpointGroupJournalRecords(
	certificate checkpointGroupCertificate,
) error {
	if c == nil || c.journal == nil || c.journal.Cursor() == 0 {
		return nil
	}
	lastTxn := certificate.txnBase
	return c.journal.Replay(
		c.journal.BaseGeneration(),
		func(record storeio.RecoveryRecord) error {
			if record.Kind != storeio.RecoveryRecordKindConditionalBatch {
				return fmt.Errorf(
					"%w: fixed member contains journal kind %d",
					ErrCheckpointGroupCorrupt, record.Kind,
				)
			}
			conditional := record.Conditional
			if conditional.MarkerID != certificate.markerID ||
				conditional.MarkerEpoch != certificate.markerEpoch ||
				conditional.TxnID <= lastTxn {
				return fmt.Errorf(
					"%w: conditional transaction identity or order after %d",
					ErrCheckpointGroupCorrupt, lastTxn,
				)
			}
			lastTxn = conditional.TxnID
			return nil
		},
	)
}

func validateCheckpointCommittedTargets(
	decisions *storeio.TxnDecisions,
	collections []*Table,
	txnHighWater uint64,
) error {
	byStore := make(map[[16]byte]*Table, len(collections))
	preparesByStore := make(
		map[[16]byte]map[conditionalPrepareIdentity]struct{}, len(collections),
	)
	for _, collection := range collections {
		byStore[collection.storeID] = collection
		prepares, err := collection.conditionalPrepares()
		if err != nil {
			return err
		}
		preparesByStore[collection.storeID] = prepares
	}
	markerID, epoch := decisions.MarkerID(), decisions.Epoch()
	var result error
	decisions.RangeDecisions(func(txnID uint64, targets []storeio.TxnTableRef) bool {
		if txnID > txnHighWater {
			return true
		}
		for _, target := range targets {
			collection := byStore[target.StoreID]
			if collection == nil || collection.journalID != target.JournalID {
				result = fmt.Errorf(
					"%w: committed transaction %d participant",
					ErrCheckpointGroupCorrupt, txnID,
				)
				return false
			}
			if collection.journal.BaseGeneration() >= target.PreparedGeneration {
				continue
			}
			identity := conditionalPrepareIdentity{
				markerID: markerID, epoch: epoch, txnID: txnID,
				generation: target.PreparedGeneration,
			}
			if _, ok := preparesByStore[target.StoreID][identity]; !ok {
				result = fmt.Errorf(
					"%w: committed transaction %d prepare", ErrCheckpointGroupCorrupt, txnID,
				)
				return false
			}
		}
		return true
	})
	return result
}
