package replicatedstate

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"math"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/replication"
)

type scannedMutationKey struct {
	keyOffset  uint32
	keyBytes   uint32
	intentSeen bool
}

func (k scannedMutationKey) matches(arena, key []byte) bool {
	start := uint64(k.keyOffset)
	end := start + uint64(k.keyBytes)
	return end <= uint64(len(arena)) && bytes.Equal(arena[start:end], key)
}

type pagedTransactionScan struct {
	pages        uint64
	lastPage     uint64
	lastRelation replication.RelationID
	keys         transactionIdentityMultiset
	intents      transactionIdentityMultiset
}

// transactionIdentityMultiset is an additive multiset hash: the lane-wise
// sum, modulo 2^64 per lane, of SHA-256 of each identity. Equal multisets
// give equal sums in any order, so a scan never retains the identities.
type transactionIdentityMultiset struct {
	count uint64
	sum   [4]uint64
}

func (set *transactionIdentityMultiset) add(relation replication.RelationID, keyHash [sha256.Size]byte) {
	var material [2 + sha256.Size]byte
	binary.LittleEndian.PutUint16(material[0:2], uint16(relation))
	copy(material[2:], keyHash[:])
	digest := sha256.Sum256(material[:])
	for lane := range set.sum {
		set.sum[lane] += binary.LittleEndian.Uint64(digest[lane*8:])
	}
	set.count++
}

var scannedTransactionMutationDigestDomain = [...]byte{
	'V', 'i', 'b', 'e', 'D', 'B', '/', 't', 'x', 'n', '/', 'r', 'e', 'l', '/', '1', 0,
}

// A packed target has one canonical batch. A paged target has one per
// page. Only the latter needs both hashes, since its relation count is
// unknown until the next page starts.
type mutationScan struct {
	current      *scannedTransactionControl
	batch        hash.Hash
	plain        hash.Hash
	chain        distributedtxn.Digest
	relations    uint16
	mutations    uint64
	lastRelation replication.RelationID
}

func (s *mutationScan) writeRow(view TransactionRelationPayloadView, scratch *transactionScanScratch) error {
	if s.relations == math.MaxUint16 || s.mutations > math.MaxUint32-uint64(view.Count) {
		return ErrTransactionStateCorrupt
	}
	raw := view.MutationBytes()
	if view.Paged || s.current.control.PayloadRelationCount > 1 {
		header := &scratch.header
		binary.LittleEndian.PutUint16(header[0:2], uint16(view.Relation))
		binary.LittleEndian.PutUint16(header[2:4], uint16(view.Count))
		binary.LittleEndian.PutUint32(header[4:8], uint32(len(raw)))
		_, _ = s.batch.Write(header[:])
	}
	_, _ = s.batch.Write(raw)
	if view.Paged {
		_, _ = s.plain.Write(raw)
	}
	s.relations++
	s.mutations += uint64(view.Count)
	s.lastRelation = view.Relation
	return nil
}

func (s *mutationScan) digest(scratch *transactionScanScratch) distributedtxn.Digest {
	h := s.batch
	var material [len(scannedTransactionMutationDigestDomain) + 8 + sha256.Size]byte
	n := copy(material[:], scannedTransactionMutationDigestDomain[:])
	binary.LittleEndian.PutUint16(material[n:n+2], s.relations)
	if s.relations == 1 {
		binary.LittleEndian.PutUint16(material[n+2:n+4], uint16(s.lastRelation))
		if s.plain != nil {
			h = s.plain
		}
	}
	binary.LittleEndian.PutUint32(material[n+4:n+8], uint32(s.mutations))
	_ = h.Sum(scratch.digest[:0])
	copy(material[n+8:], scratch.digest[:])
	return sha256.Sum256(material[:])
}

func (s *mutationScan) finishPacked(scratch *transactionScanScratch) error {
	if s.current == nil {
		return nil
	}
	control := &s.current.control
	if s.relations != control.PayloadRelationCount || s.mutations != control.PayloadCount {
		return fmt.Errorf("%w: packed relation row counts", ErrTransactionStateCorrupt)
	}
	if s.digest(scratch) != control.MutationDigest {
		return fmt.Errorf("%w: packed relation mutation digest", ErrTransactionStateCorrupt)
	}
	return nil
}

func (s *mutationScan) finishPage(scratch *transactionScanScratch) {
	s.chain = distributedtxn.AdvanceTargetPageChain(s.chain, s.current.paged.lastPage, s.digest(scratch))
	s.plain.Reset()
	s.batch.Reset()
	s.relations, s.mutations, s.lastRelation = 0, 0, 0
}

func (s *mutationScan) finishPaged(scratch *transactionScanScratch) error {
	if s.current == nil {
		return nil
	}
	s.finishPage(scratch)
	control := &s.current.control
	s.current = nil
	// Only a target whose every page is still resident can be checked;
	// a release removes pages from the front.
	if control.PagesReleased != 0 {
		return nil
	}
	switch distributedtxn.TargetState(control.State) {
	case distributedtxn.TargetStaged:
		if control.PrepareResultCode == 0 && s.chain != control.PageChain {
			return fmt.Errorf("%w: paged target page chain", ErrTransactionStateCorrupt)
		}
	case distributedtxn.TargetPrepared:
		if distributedtxn.FinishTargetPageChain(s.chain, control.PagesStaged) != control.MutationDigest {
			return fmt.Errorf("%w: paged target page root", ErrTransactionStateCorrupt)
		}
	}
	return nil
}

func (t *transactionImageScanner) observeMutation(key, value []byte) error {
	view, openErr := OpenTransactionRelationPayload(value)
	want, n, keyErr := view.RowKey()
	summary := t.controls.getOrZero(scannedTransactionKey{role: distributedtxn.ReplicatedRoleTarget, id: view.ID}, rsScannedTxnKeyHash)
	if openErr != nil || keyErr != nil || !bytes.Equal(key, want[:n]) || summary == nil ||
		view.Paged && (!summary.control.Paged || view.Page < summary.control.PagesReleased ||
			view.Page >= summary.control.PagesStaged) {
		return errors.Join(openErr, keyErr, ErrTransactionStateCorrupt)
	}
	if view.Paged {
		if err := t.observePagedRow(summary, view); err != nil {
			return err
		}
	} else if err := t.observePackedRow(summary, view); err != nil {
		return err
	}
	summary.mutationRows += uint64(view.Count)
	summary.residentMutation += uint64(len(key) + len(value))
	t.payloadRows++
	return t.addResidentBytes(len(key), len(value))
}

func (t *transactionImageScanner) observePackedRow(summary *scannedTransactionControl, view TransactionRelationPayloadView) error {
	s := &t.packed
	if s.current != summary {
		if err := s.finishPacked(t.scratch); err != nil {
			return err
		}
		s.current = summary
		if s.batch == nil {
			s.batch = sha256.New()
		} else {
			s.batch.Reset()
		}
		s.relations, s.mutations, s.lastRelation = 0, 0, 0
	}
	if view.Relation <= s.lastRelation {
		return ErrTransactionStateCorrupt
	}
	if err := s.writeRow(view, t.scratch); err != nil {
		return err
	}
	mutations := view.Batch.Mutations()
	for mutations.Next() {
		mutation := mutations.Mutation()
		mutationIdentity := transactionIntentIdentity{
			relation: view.Relation, digest: sha256.Sum256(mutation.Key),
		}
		if prior, exists := summary.mutationKeys.get(mutationIdentity, rsIntentIDHash); exists {
			if !prior.matches(t.intentKeys, mutation.Key) {
				return fmt.Errorf("%w: mutation key hash collision", ErrTransactionStateCorrupt)
			}
			continue
		}
		if uint64(len(t.intentKeys))+uint64(len(mutation.Key)) > math.MaxUint32 {
			return fmt.Errorf("%w: transaction intent key arena", ErrTransactionStateCorrupt)
		}
		offset := len(t.intentKeys)
		t.intentKeys = append(t.intentKeys, mutation.Key...)
		summary.mutationKeys.set(mutationIdentity, scannedMutationKey{
			keyOffset: uint32(offset), keyBytes: uint32(len(mutation.Key)),
		}, rsIntentIDHash)
	}
	return nil
}

func (t *transactionImageScanner) observePagedRow(summary *scannedTransactionControl, view TransactionRelationPayloadView) error {
	s := &t.paged
	scan := &summary.paged
	if s.current != summary {
		if err := s.finishPaged(t.scratch); err != nil {
			return err
		}
		s.current = summary
		if s.plain == nil {
			s.plain, s.batch = sha256.New(), sha256.New()
		}
		s.chain = distributedtxn.TargetPageChainSeed(view.ID)
	} else if view.Page != scan.lastPage {
		s.finishPage(t.scratch)
	}
	if err := s.writeRow(view, t.scratch); err != nil {
		return err
	}
	switch {
	case scan.pages == 0 || view.Page > scan.lastPage:
		if scan.pages != 0 && view.Page != scan.lastPage+1 {
			return fmt.Errorf("%w: paged target page gap", ErrTransactionStateCorrupt)
		}
		if scan.pages == 0 && view.Page != summary.control.PagesReleased {
			return fmt.Errorf("%w: paged target first page", ErrTransactionStateCorrupt)
		}
		scan.pages++
		scan.lastPage = view.Page
	case view.Page != scan.lastPage || view.Relation <= scan.lastRelation:
		return fmt.Errorf("%w: paged target row order", ErrTransactionStateCorrupt)
	}
	scan.lastRelation = view.Relation
	// Repeats of one key within a relation batch fold into one intent.
	// Pages are key-disjoint, which the stage enforces as a no vote.
	var distinct rsFlatTable[[sha256.Size]byte, struct{}]
	distinct.initCap(int(view.Count))
	mutations := view.Batch.Mutations()
	for mutations.Next() {
		digest := sha256.Sum256(mutations.Mutation().Key)
		if distinct.has(digest, rsSHA256Hash) {
			continue
		}
		distinct.set(digest, struct{}{}, rsSHA256Hash)
		scan.keys.add(view.Relation, digest)
	}
	return nil
}

func (t *transactionImageScanner) observeIntent(key, value []byte) error {
	view, openErr := OpenTransactionIntent(value)
	want, keyErr := view.StorageKey()
	summary := t.controls.getOrZero(scannedTransactionKey{
		role: distributedtxn.ReplicatedRoleTarget, id: view.ID,
	}, rsScannedTxnKeyHash)
	if openErr != nil || keyErr != nil || !bytes.Equal(key, want[:]) || summary == nil {
		return errors.Join(openErr, keyErr, ErrTransactionStateCorrupt)
	}
	if summary.control.Paged {
		summary.paged.intents.add(view.Relation, view.KeyHash)
		t.pagedIntentRows++
	} else {
		identity := transactionIntentIdentity{relation: view.Relation, digest: view.KeyHash}
		mutationKey, found := summary.mutationKeys.get(identity, rsIntentIDHash)
		if !found || mutationKey.intentSeen || !mutationKey.matches(t.intentKeys, view.RawKey) {
			return ErrTransactionStateCorrupt
		}
		if t.intents.has(identity, rsIntentIDHash) {
			return fmt.Errorf("%w: duplicate intent ownership", ErrTransactionStateCorrupt)
		}
		t.intents.set(identity, reopenedTransactionIntentOwner{
			id: view.ID, keyOffset: mutationKey.keyOffset, keyBytes: mutationKey.keyBytes,
		}, rsIntentIDHash)
		mutationKey.intentSeen = true
		summary.mutationKeys.set(identity, mutationKey, rsIntentIDHash)
	}
	summary.intentRows++
	summary.residentIntent += uint64(len(key) + len(value))
	t.intentRows++
	return t.addResidentBytes(len(key), len(value))
}
