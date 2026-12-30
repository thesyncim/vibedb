package durable

import (
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibekit/bytemap"
	"github.com/thesyncim/vibekit/tablename"
)

func validateTransactionTableRequests(directory os.FileInfo, requests []TransactionTableOpen) error {
	infos := make([]os.FileInfo, len(requests))
	for i := range requests {
		file := requests[i].File
		if file == nil {
			return fmt.Errorf("%w: nil table file at request %d", ErrTxnTable, i)
		}
		for previous := 0; previous < i; previous++ {
			if requests[previous].File == file {
				return fmt.Errorf("%w: duplicate table file at request %d", ErrTxnTable, i)
			}
		}
		info, statErr := file.Stat()
		if statErr != nil {
			return statErr
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("%w: request %d is not a regular file", ErrTxnTable, i)
		}
		for previous := 0; previous < i; previous++ {
			if os.SameFile(info, infos[previous]) {
				return fmt.Errorf("%w: requests %d and %d name the same physical file", ErrTxnTable, previous, i)
			}
		}
		infos[i] = info
		matches, matchErr := storeio.FileMatchesDirectory(directory, file)
		if matchErr != nil {
			return fmt.Errorf("vibedb: prove table transaction directory: %w", matchErr)
		}
		if !matches {
			return ErrTransactionLogDirectoryMismatch
		}
	}
	return nil
}

func advanceTxnWatermark(prev, next storeio.TxnWatermark) storeio.TxnWatermark {
	if next == (storeio.TxnWatermark{}) {
		return prev
	}
	if prev == (storeio.TxnWatermark{}) || next.MarkerID != prev.MarkerID {
		return next
	}
	if next.Epoch > prev.Epoch || (next.Epoch == prev.Epoch && next.TxnID > prev.TxnID) {
		return next
	}
	return prev
}

func (c *Table) effectiveTxnWatermark(explicit storeio.TxnWatermark) storeio.TxnWatermark {
	wm := c.txnWatermark
	if c != nil && c.journalReplaying {
		wm = advanceTxnWatermark(wm, c.replayTxnWatermark)
	}
	return advanceTxnWatermark(wm, explicit)
}

// validateTxnDecisionWatermarks fails closed whenever txn.vtm is rolled back,
// truncated, or corrupted behind any participant table's durable watermark.
// A different MarkerID is permitted here because L4 removes a fully discharged
// marker before a later transaction mints a new identity; any live conditional
// prepare from the old marker is still fenced by targetBindingResolver.
// A strictly newer epoch is permitted because recycle advances Epoch only after
// every conditional record in the prior epoch has been folded past.
func validateTxnDecisionWatermarks(
	decisions *storeio.TxnDecisions, collections []*Table,
) error {
	if decisions == nil {
		return nil
	}
	markerID, epoch, maxTxnID := decisions.MarkerID(), decisions.Epoch(), decisions.MaxTxnID()
	for _, c := range collections {
		if c == nil {
			continue
		}
		st := c.state.Load()
		if st == nil {
			continue
		}
		wm := st.root.TxnWatermark
		if wm == (storeio.TxnWatermark{}) || wm.MarkerID != markerID {
			continue
		}
		if wm.Epoch > epoch {
			return fmt.Errorf("%w: transaction decision log epoch %d is behind table store %x watermark epoch %d (marker %x)", storeio.ErrTxnMarkerCorrupt, epoch, c.storeID, wm.Epoch, wm.MarkerID)
		}
		if wm.Epoch == epoch && wm.TxnID > maxTxnID {
			return fmt.Errorf("%w: transaction decision log max txn %d is behind table store %x watermark txn %d (marker %x epoch %d)", storeio.ErrTxnMarkerCorrupt, maxTxnID, c.storeID, wm.TxnID, wm.MarkerID, wm.Epoch)
		}
	}
	return nil
}

// Recovery checks the catalog twice, before and after replay. Within one
// check, prove target coverage and marker retention from the same journal
// scan. Uncommitted prepares can pin a marker even if every decision retired.
type txnRecoveryProof struct {
	discharged bool
	holds      bool
}

func validateTxnDecisionTables(
	decisions *storeio.TxnDecisions, collections []*Table,
) (txnRecoveryProof, error) {
	proof := txnRecoveryProof{discharged: true}
	if decisions == nil {
		return proof, nil
	}
	// A single marker and epoch govern this check. Store only the
	// remaining identity fields, with the first prepare inline.
	type prepare struct{ txnID, generation uint64 }
	type participant struct {
		table    *Table
		first    prepare
		hasFirst bool
		more     []prepare
	}
	participants := make([]participant, 0, len(collections))
	byStore := bytemap.NewTable[int](len(collections))
	markerID, epoch := decisions.MarkerID(), decisions.Epoch()
	for _, c := range collections {
		if c == nil {
			continue
		}
		entry := participant{table: c}
		c.writer.Lock()
		err := c.visitConditionalPrepares(func(id conditionalPrepareIdentity) {
			if id.markerID != markerID || id.epoch != epoch {
				return
			}
			key := prepare{id.txnID, id.generation}
			if !entry.hasFirst {
				entry.first, entry.hasFirst = key, true
				return
			}
			if entry.first == key || slices.Contains(entry.more, key) {
				return
			}
			entry.more = append(entry.more, key)
		})
		c.writer.Unlock()
		if err != nil {
			return txnRecoveryProof{}, err
		}
		byStore.Put(c.storeID[:], len(participants))
		participants = append(participants, entry)
		proof.holds = proof.holds || entry.hasFirst
	}
	var validationErr error
	decisions.RangeDecisions(func(
		txnID uint64, targets []storeio.TxnTableRef) bool {
		for _, p := range targets {
			if decisions.Retired(p.StoreID) {
				continue
			}
			pIdx, exists := byStore.Get(p.StoreID[:])
			if !exists {
				validationErr = fmt.Errorf("%w: store %x", ErrTransactionTableMissing, p.StoreID)
				return false
			}
			entry := &participants[pIdx]
			c := entry.table
			if c.journalID != p.JournalID {
				validationErr = fmt.Errorf("%w: journal identity mismatch for store %x", ErrTransactionTableMissing, p.StoreID)
				return false
			}
			// A selected root at PreparedGeneration is not consumption proof: a
			// narrower replay may have checkpointed only a prefix while retaining
			// the conditional record. Only an exact live prepare or a paired journal
			// base advanced past it by a successful recycle proves recoverability.
			if c.journal != nil && c.journal.BaseGeneration() >= p.PreparedGeneration {
				continue
			}
			proof.discharged = false
			key := prepare{txnID, p.PreparedGeneration}
			if entry.hasFirst && entry.first == key {
				continue
			}
			if !slices.Contains(entry.more, key) {
				validationErr = fmt.Errorf("%w: store %x journal %x has neither a recycled base covering generation %d nor exact transaction %d prepare at that generation", ErrTransactionTableMissing, p.StoreID, p.JournalID, p.PreparedGeneration, txnID)
				return false
			}
		}
		return true
	})
	return proof, validationErr
}

type conditionalPrepareIdentity struct {
	markerID   [16]byte
	epoch      uint64
	txnID      uint64
	generation uint64
}

func (c *Table) visitConditionalPrepares(visit func(conditionalPrepareIdentity)) error {
	if c == nil || c.journal == nil || c.journal.Cursor() == 0 {
		return nil
	}
	return c.journal.Replay(c.journal.BaseGeneration(), func(rec storeio.RecoveryRecord) error {
		if rec.Kind == storeio.RecoveryRecordKindConditionalBatch {
			visit(conditionalPrepareIdentity{markerID: rec.Conditional.MarkerID, epoch: rec.Conditional.MarkerEpoch, txnID: rec.Conditional.TxnID, generation: rec.Generation})
		}
		return nil
	})
}

func txnDecisionsNameStore(
	decisions *storeio.TxnDecisions, storeID [16]byte,
) bool {
	if decisions == nil || decisions.Retired(storeID) {
		return false
	}
	found := false
	decisions.RangeDecisions(func(
		_ uint64, targets []storeio.TxnTableRef) bool {
		for _, p := range targets {
			if p.StoreID == storeID {
				found = true
				return false
			}
		}
		return true
	})
	return found
}

func targetBindingResolver(
	decisions *storeio.TxnDecisions, storeID, journalID [16]byte,
) recoveryJournalDecisionResolver {
	return func(
		markerID [16]byte, epoch, txnID, preparedGeneration uint64,
	) (bool, error) {
		if decisions == nil || markerID != decisions.MarkerID() ||
			epoch != decisions.Epoch() {
			return false, ErrTransactionTableBinding
		}
		targets, ok := decisions.Lookup(markerID, epoch, txnID)
		if !ok {
			return false, nil
		}
		for _, p := range targets {
			if p.StoreID == storeID && p.JournalID == journalID &&
				p.PreparedGeneration == preparedGeneration {
				return true, nil
			}
		}
		return false, ErrTransactionTableBinding
	}
}

func absentLogResolver() recoveryJournalDecisionResolver {
	return func([16]byte, uint64, uint64, uint64) (bool, error) {
		return false, ErrTransactionLogMissing
	}
}

// directoryHoldsAnyConditional reports whether any stable recovery-journal
// sidecar under root still holds a conditional record. Caller-owned catalogs
// (notably SQL) use current opaque storage identities rather than
// tablename's encoded names. Arbitrary files that merely share the
// journal suffix are outside the database namespace and must remain untouched.
// Used for absent-marker and mint-residue policy before tables are opened;
// root keeps the scan in the same physical directory whose marker was checked.
func directoryHoldsAnyConditional(root *os.Root) (bool, error) {
	if root == nil {
		return false, fmt.Errorf("vibedb: transaction recovery directory is not open")
	}
	directory, err := root.Open(".")
	if err != nil {
		return false, err
	}
	items, readErr := directory.ReadDir(-1)
	closeErr := directory.Close()
	if readErr != nil || closeErr != nil {
		return false, errors.Join(readErr, closeErr)
	}
	for _, item := range items {
		base := item.Name()
		if !databaseTxnRecoveryJournalName(base) {
			continue
		}
		file, err := openRegularCatalogFile(root, base, os.O_RDONLY, "recovery journal")
		if err != nil {
			return false, err
		}
		holds, _, _, bindingErr := journalConditionalBinding(file)
		if bindingErr != nil {
			return false, bindingErr
		}
		if holds {
			return true, nil
		}
	}
	return false, nil
}

// databaseTxnRecoveryJournalName admits the two current database-owned journal
// namespaces: reversible durable table names and SQL's 32-byte opaque
// storage identities encoded as 64 lowercase hexadecimal characters. It does
// not claim arbitrary application sidecars ending in .rjournal.
func databaseTxnRecoveryJournalName(base string) bool {
	if _, canonical := tablename.DecodeJournal(base); canonical {
		return true
	}
	const sqlStorageIdentityHexLength = 64
	const sqlJournalSuffix = tablename.PrimarySuffix + tablename.JournalSuffix
	if !strings.HasSuffix(base, sqlJournalSuffix) {
		return false
	}
	identity := strings.TrimSuffix(base, sqlJournalSuffix)
	if len(identity) != sqlStorageIdentityHexLength {
		return false
	}
	for i := range identity {
		c := identity[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func requestsHoldAnyConditional(
	requests []TransactionTableOpen,
) (bool, error) {
	for i := range requests {
		if requests[i].File == nil {
			continue
		}
		holds, _, _, err := journalFileConditionalBinding(
			RecoveryJournalPath(requests[i].File.Name()),
		)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return false, err
		}
		if holds {
			return true, nil
		}
	}
	return false, nil
}

// journalFileConditionalBinding opens a journal file and reports whether its
// live window holds any kind-4 record, returning one observed binding for the
// absent-log epoch plumbing.
func journalFileConditionalBinding(
	path string,
) (holds bool, markerID [16]byte, epoch uint64, err error) {
	file, err := os.Open(path)
	if err != nil {
		return false, [16]byte{}, 0, err
	}
	return journalConditionalBinding(file)
}

// journalConditionalBinding consumes file on every return path.
func journalConditionalBinding(
	file *os.File,
) (holds bool, markerID [16]byte, epoch uint64, err error) {
	journal, err := storeio.InspectRecoveryJournal(file)
	if err != nil {
		return false, [16]byte{}, 0, errors.Join(err, file.Close())
	}
	defer func() {
		// RecoveryJournalInspection owns and closes file after a successful open.
		err = errors.Join(err, journal.Close())
	}()
	last, found := journal.LastConditional()
	return found, last.MarkerID, last.MarkerEpoch, nil
}

// peekTableConditionalEpoch returns a kind-4 MarkerEpoch from the
// table's paired journal, if any. Open uses it so the absent-log resolver
// is reached for uncovered records (epoch checks run before the resolver).
func peekTableConditionalEpoch(primaryPath string) (uint64, bool, error) {
	path := RecoveryJournalPath(primaryPath)
	holds, _, epoch, err := journalFileConditionalBinding(path)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, false, nil
		}
		return 0, false, err
	}
	return epoch, holds, nil
}

func isTxnMarkerFilename(base string) bool {
	return base == txnMarkerFilename
}

func validateTxnMarkerLayout(root *os.Root, base string) error {
	info, err := root.Lstat(base)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("%w: reserved database entry %q is not a regular non-symlink file", ErrUnsupportedDatabaseLayout, base)
	}
	return nil
}
