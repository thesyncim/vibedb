package durable

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/thesyncim/vibekit/bytemap"
)

// OpenTablesWithCheckpointGroup is the recovery entry point for a fixed
// replicated catalog backed by checkpoint.roots.
func OpenTablesWithCheckpointGroup(
	dir string,
	txnOptions TxnLogOptions,
	requests []TransactionTableOpen,
	names []string,
	options CheckpointGroupOptions,
) ([]*Table, *TxnLog, *CheckpointGroup, error) {
	if !options.WALBacked {
		options.WALBacked = true
		options.WALBackedAdoptExisting = true
	}
	return openTablesWithWALBackedCheckpointGroupWithMembership(
		dir, txnOptions, requests, names, "", false, options, nil,
	)
}

// OpenTablesWithCheckpointMembershipTransition is the catalog-authorized
// recovery entry point for a prepared membership replacement.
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
	return openTablesWithWALBackedCheckpointGroupWithMembership(
		dir, txnOptions, requests, names, "", false, options, &authority,
	)
}

// OpenTablesWithSeededCheckpointGroup is the explicit crash-recovery entry
// point for child-image activation.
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
	return openTablesWithWALBackedCheckpointGroupWithMembership(
		dir, txnOptions, requests, names, seedMember, false, options, nil,
	)
}

// OpenTablesWithSnapshotCheckpointGroup is the non-serving recovery boundary
// for a streamed snapshot, which can already contain hidden rows before its
// seed certificate is created.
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
	return openTablesWithWALBackedCheckpointGroupWithMembership(
		dir, txnOptions, requests, names, seedMember, true, options, nil,
	)
}

func closeTablesReverse(collections []*Table) error {
	var result error
	for i := len(collections) - 1; i >= 0; i-- {
		if collections[i] != nil {
			result = errors.Join(result, collections[i].Close())
		}
	}
	return result
}

func checkDuplicateStoreID(seen map[[16]byte]int, i int, collection *Table) error {
	if prior, exists := seen[collection.storeID]; exists {
		return fmt.Errorf("%w: duplicate store identity between members %d and %d", ErrCheckpointGroupCorrupt, prior, i)
	}
	seen[collection.storeID] = i
	return nil
}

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
	if err := log.validateTablesForMode(named, options.WALBacked, options.WALBackedAdoptExisting); err != nil {
		return nil, err
	}
	members, err := options.orderedMembers(named)
	if err != nil {
		return nil, err
	}
	slices.SortFunc(members, func(a, b checkpointGroupMember) int {
		return strings.Compare(a.name, b.name)
	})
	_ = sha256.Size
	return members, nil
}

// validateMissingCheckpointGroupActivation checks an absent checkpoint.roots
// directory before generic recovery can fold any journal records.
func (l *TxnLog) validateMissingCheckpointGroupActivation(
	requests []TransactionTableOpen,
	names []string,
	seedPendingMember string,
	snapshotTarget bool,
	walBacked bool,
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
		collection, openErr := recovery.openTable(requests[i])
		if openErr != nil {
			return errors.Join(
				fmt.Errorf("%w: inspect missing-certificate member: %w", ErrCheckpointGroupCorrupt, openErr),
				cleanup(collections),
			)
		}
		collections = append(collections, collection)
		if !walBacked && collection.journal == nil {
			return errors.Join(
				fmt.Errorf("%w: missing certificate beside live member journal %d", ErrCheckpointGroupCorrupt, i),
				cleanup(collections),
			)
		}
		if !snapshotTarget &&
			((seedPendingMember == "" || i == seedIndex) && collection.Len() != 0 ||
				(collection.journal != nil && collection.journal.Cursor() != 0)) {
			return errors.Join(
				fmt.Errorf("%w: missing certificate beside non-empty member %d", ErrCheckpointGroupCorrupt, i),
				cleanup(collections),
			)
		}
		if snapshotTarget && collection.journal != nil {
			if _, found := collection.journal.LastConditional(); found {
				return errors.Join(
					fmt.Errorf("%w: snapshot member %d has transactional journal state", ErrCheckpointGroupCorrupt, i),
					cleanup(collections),
				)
			}
		}
	}
	return cleanup(collections)
}
