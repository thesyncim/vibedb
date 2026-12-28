package replicatedstate

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"hash"
	"math"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/replication"
)

type scannedTransactionKey struct {
	role distributedtxn.ReplicatedRole
	id   distributedtxn.ID
}

type transactionIntentIdentity struct {
	relation replication.RelationID
	digest   [sha256.Size]byte
}

type reopenedTransactionIntentOwner struct {
	id        distributedtxn.ID
	keyOffset uint32
	keyBytes  uint32
}

type scannedTransactionControl struct {
	control TransactionControl

	residentControl  uint64
	residentPayload  uint64
	residentManifest uint64
	residentMutation uint64
	residentIntent   uint64
	intentRows       uint64
	manifest         *scannedManifestCreation

	mutationRows uint64
	mutationKeys rsFlatTable[transactionIntentIdentity, scannedMutationKey]

	// A paged target is verified in memory bounded by one page: its
	// relation rows and intents each fold into an order-independent multiset
	// digest of (relation, key hash) identities, and the two must agree.
	paged pagedTransactionScan
}

// Manifest payload rows retain only the fixed coordinator header. Its original
// creation digest also covers the canonical initial page pack, so retain this
// small owned header until the ordered page scan authenticates that prefix.
type scannedManifestCreation struct {
	descriptor    distributedtxn.ManifestDescriptor
	nextPage      uint32
	nextTarget    uint64
	encodedBytes  uint64
	chain         distributedtxn.Digest
	coordinator   [distributedtxn.ReplicatedManifestCoordinatorRecordBytes]byte
	authenticated bool
}

type scannedTransactions struct {
	intents    rsFlatTable[transactionIntentIdentity, reopenedTransactionIntentOwner]
	intentKeys []byte
	activation *SplitCaptureActivation
	// prepared lists the prepare timestamp of every prepared target.
	prepared []hlc.Timestamp
	// retired lists every terminal/retired TransactionControl for reclamation.
	retired []retiredTransactionEntry
}

// Only active controls retain child-row summaries. The ordered scan needs
// one reusable decode workspace and one digest stream of each kind.
type transactionImageScanner struct {
	controls   rsFlatTable[scannedTransactionKey, *scannedTransactionControl]
	retired    []retiredTransactionEntry
	intents    rsFlatTable[transactionIntentIdentity, reopenedTransactionIntentOwner]
	intentKeys []byte

	controlCount    uint64
	payloadRows     uint64
	intentRows      uint64
	pagedIntentRows uint64
	residentBytes   uint64

	scratch         *transactionScanScratch
	pages           transactionManifestScratch
	creationControl *scannedTransactionControl
	creationHash    hash.Hash
	packed, paged   mutationScan
}

// Controls sort before all child rows. Allocate once on the first control
// and reuse the hash input and output buffers for every subsequent row.
type transactionScanScratch struct {
	scopes [distributedtxn.MaxIntentScopes]distributedtxn.IntentScope
	header [8]byte
	digest distributedtxn.Digest
}

func (t *transactionImageScanner) init(state *State) {
	t.controls.initCap(int(state.ActiveTransactionCount))
	t.intents.initCap(int(state.TransactionIntentRows))
	t.intentKeys = make([]byte, 0, min(int(state.TransactionResidentBytes), 1<<20))
}

func (t *transactionImageScanner) observeControl(state *State, key, value []byte) error {
	if t.scratch == nil {
		t.scratch = new(transactionScanScratch)
	}
	view, openErr := OpenTransactionControlInto(value, t.scratch.scopes[:])
	want, keyErr := view.StorageKey()
	if openErr != nil || keyErr != nil || !bytes.Equal(key, want[:]) ||
		view.LastAppliedIndex > state.Applied {
		return errors.Join(openErr, keyErr, ErrTransactionStateCorrupt)
	}
	if t.controlCount >= state.TransactionControlCount {
		return fmt.Errorf("%w: excessive transaction control", ErrTransactionStateCorrupt)
	}
	control := view.TransactionControl
	control.IntentScopes = nil
	t.controlCount++
	if transactionControlActive(control) {
		identity := scannedTransactionKey{role: view.Role, id: view.ID}
		if t.controls.has(identity, rsScannedTxnKeyHash) {
			return fmt.Errorf("%w: duplicate active transaction control", ErrTransactionStateCorrupt)
		}
		t.controls.set(identity, &scannedTransactionControl{
			control:         control,
			residentControl: uint64(len(key) + len(value)),
		}, rsScannedTxnKeyHash)
	} else if uint64(len(key)+len(value)) != control.ResidentControlBytes {
		return fmt.Errorf("%w: terminal transaction control bytes", ErrTransactionStateCorrupt)
	} else {
		t.retired = append(t.retired, retiredTransactionEntry{
			lastApplied:   control.LastAppliedIndex,
			key:           want,
			residentBytes: control.ResidentControlBytes,
		})
	}
	return t.addResidentBytes(len(key), len(value))
}

func (t *transactionImageScanner) observePayload(key, value []byte) error {
	view, openErr := OpenTransactionCoordinatorPayload(value)
	want, keyErr := view.StorageKey()
	summary := t.controls.getOrZero(scannedTransactionKey{
		role: distributedtxn.ReplicatedRoleCoordinator, id: view.ID,
	}, rsScannedTxnKeyHash)
	if openErr != nil || keyErr != nil || !bytes.Equal(key, want[:]) || summary == nil ||
		summary.residentPayload != 0 || view.Kind != summary.control.PayloadKind {
		return errors.Join(openErr, keyErr, ErrTransactionStateCorrupt)
	}
	summary.residentPayload = uint64(len(key) + len(value))
	switch view.Kind {
	case distributedtxn.ReplicatedPayloadInteractiveCoordinator:
		if !transactionInteractiveCoordinatorPayloadValid(summary.control, view.Payload) {
			return ErrTransactionStateCorrupt
		}
	case distributedtxn.ReplicatedPayloadCoordinator:
		var targetScratch [distributedtxn.MaxInlineTargets]distributedtxn.TransactionTargetRef
		record, recordErr := distributedtxn.OpenCoordinatorInto(view.Payload, targetScratch[:])
		if recordErr != nil || view.Digest != summary.control.PayloadDigest ||
			uint64(len(view.Payload)) != summary.control.PayloadBytes ||
			uint64(len(record.Targets)) != summary.control.PayloadCount {
			return errors.Join(recordErr, ErrTransactionStateCorrupt)
		}
	default:
		record, recordErr := distributedtxn.OpenManifestCoordinator(view.Payload)
		if recordErr != nil || len(view.Payload) != distributedtxn.ReplicatedManifestCoordinatorRecordBytes ||
			record.Manifest.EncodedBytes != summary.control.PayloadBytes ||
			record.Manifest.TargetCount != summary.control.PayloadCount {
			return errors.Join(recordErr, ErrTransactionStateCorrupt)
		}

		summary.manifest = &scannedManifestCreation{descriptor: record.Manifest}
		copy(summary.manifest.coordinator[:], view.Payload)
	}
	t.payloadRows++
	return t.addResidentBytes(len(key), len(value))
}

func (t *transactionImageScanner) observeManifestPage(key, value []byte) error {
	t.pages.prepare()
	view, openErr := OpenTransactionManifestPageInto(value, t.pages.targets, t.pages.identities)
	want, keyErr := view.StorageKey()
	summary := t.controls.getOrZero(scannedTransactionKey{
		role: distributedtxn.ReplicatedRoleCoordinator, id: view.ID,
	}, rsScannedTxnKeyHash)
	if openErr != nil || keyErr != nil || !bytes.Equal(key, want[:]) || summary == nil ||
		summary.control.PayloadKind != distributedtxn.ReplicatedPayloadManifestCoordinator ||
		summary.manifest == nil ||
		view.Index != summary.manifest.nextPage ||
		view.FirstTarget != summary.manifest.nextTarget {
		return errors.Join(openErr, keyErr, ErrTransactionStateCorrupt)
	}

	if err := t.authenticateCreation(summary, view); err != nil {
		return err
	}
	summary.manifest.nextPage++
	summary.manifest.nextTarget += uint64(view.TargetCount)
	if summary.manifest.encodedBytes > math.MaxUint64-uint64(len(view.Raw)) {
		return ErrTransactionStateCorrupt
	}
	summary.manifest.encodedBytes += uint64(len(view.Raw))
	summary.manifest.chain = advanceTransactionManifestChain(
		summary.manifest.chain, view.Index, view.Digest,
	)
	summary.residentManifest += uint64(len(key) + len(value))
	t.payloadRows++
	return t.addResidentBytes(len(key), len(value))
}

func (t *transactionImageScanner) authenticateCreation(summary *scannedTransactionControl, view TransactionManifestPageView) error {
	// A manifest begin starts with exactly min(total pages,
	// MaxManifestSegmentsPerCommand). Later appends must not change the
	// immutable creation/retry digest. Pages are ordered by transaction
	// and ordinal, allowing one streaming hash for the scan.
	initialPages := min(summary.manifest.descriptor.SegmentCount,
		distributedtxn.MaxManifestSegmentsPerCommand)
	if view.Index >= initialPages {
		return nil
	}
	if view.Index == 0 {
		t.creationControl = summary
		if t.creationHash == nil {
			t.creationHash = sha256.New()
		} else {
			t.creationHash.Reset()
		}
		_, _ = t.creationHash.Write(summary.manifest.coordinator[:])
	}
	if t.creationControl != summary {
		return ErrTransactionStateCorrupt
	}
	_, _ = t.creationHash.Write(view.Raw)
	if view.Index != 0 && view.Index+1 != initialPages {
		return nil
	}
	digest := &t.scratch.digest
	_ = t.creationHash.Sum(digest[:0])
	if view.Index == 0 && *digest != summary.control.MutationDigest {
		return fmt.Errorf("%w: manifest creation seed", ErrTransactionStateCorrupt)
	}
	if view.Index+1 == initialPages {
		if *digest != summary.control.PayloadDigest {
			return fmt.Errorf("%w: manifest creation payload", ErrTransactionStateCorrupt)
		}
		summary.manifest.authenticated = true
	}
	return nil
}

func (t *transactionImageScanner) checkCounts(state *State) error {
	if t.controlCount != state.TransactionControlCount ||
		uint64(t.controls.len()) != state.ActiveTransactionCount ||
		t.payloadRows != state.TransactionPayloadRows ||
		t.intentRows != state.TransactionIntentRows ||
		t.residentBytes != state.TransactionResidentBytes ||
		uint64(t.intents.len())+t.pagedIntentRows != state.TransactionIntentRows {
		return fmt.Errorf("%w: transaction image accounting", ErrTransactionStateCorrupt)
	}
	return nil
}

func (t *transactionImageScanner) checkControls() error {
	for i := range t.controls.slots {
		if !t.controls.slots[i].used {
			continue
		}
		summary := t.controls.slots[i].val
		control := &summary.control
		if summary.residentControl != control.ResidentControlBytes ||
			summary.residentPayload != control.ResidentPayloadBytes ||
			summary.residentManifest != control.ResidentManifestBytes ||
			summary.residentMutation != control.ResidentMutationBytes ||
			summary.residentIntent != control.ResidentIntentBytes {
			return fmt.Errorf("%w: transaction resident counters", ErrTransactionStateCorrupt)
		}

		if control.Role == distributedtxn.ReplicatedRoleCoordinator {
			if err := summary.checkCoordinator(); err != nil {
				return err
			}
			continue
		}
		if control.Paged {
			scan := summary.paged
			if scan.pages != control.PagesStaged-control.PagesReleased ||
				scan.keys != scan.intents || scan.intents.count != summary.intentRows ||
				summary.intentRows == 0 || summary.mutationRows > control.PayloadCount {
				return fmt.Errorf("%w: paged participant rows", ErrTransactionStateCorrupt)
			}
			continue
		}
		if summary.mutationRows != control.PayloadCount ||
			uint64(summary.mutationKeys.len()) != summary.intentRows ||
			summary.intentRows == 0 {
			return fmt.Errorf("%w: participant child row counts", ErrTransactionStateCorrupt)
		}
		for j := range summary.mutationKeys.slots {
			if !summary.mutationKeys.slots[j].used {
				continue
			}
			mutationKey := summary.mutationKeys.slots[j].val
			if !mutationKey.intentSeen {
				return fmt.Errorf("%w: participant mutation lacks intent", ErrTransactionStateCorrupt)
			}
		}
	}
	return nil
}

func (summary *scannedTransactionControl) checkCoordinator() error {
	control := &summary.control
	if summary.residentPayload == 0 {
		return fmt.Errorf("%w: coordinator creation payload", ErrTransactionStateCorrupt)
	}
	if control.PayloadKind != distributedtxn.ReplicatedPayloadManifestCoordinator {
		return nil
	}
	manifest := summary.manifest
	if manifest == nil ||
		!manifest.authenticated || manifest.nextPage == 0 ||
		manifest.nextTarget == 0 || manifest.encodedBytes == 0 ||
		manifest.nextPage != control.ManifestNextPage ||
		manifest.nextTarget != control.ManifestNextTarget ||
		manifest.encodedBytes != control.ManifestEncodedBytes ||
		manifest.chain != control.ManifestChainDigest {
		return fmt.Errorf("%w: manifest progress witness", ErrTransactionStateCorrupt)
	}
	descriptor := manifest.descriptor
	complete := manifest.nextPage == descriptor.SegmentCount &&
		manifest.nextTarget == descriptor.TargetCount &&
		manifest.encodedBytes == descriptor.EncodedBytes
	if complete && finishTransactionManifestRoot(
		manifest.chain, descriptor.TargetCount,
		descriptor.EncodedBytes, descriptor.SegmentCount,
	) != descriptor.Root {
		return fmt.Errorf("%w: manifest root", ErrTransactionStateCorrupt)
	}
	if distributedtxn.CoordinatorState(control.State) == distributedtxn.CoordinatorCommitted &&
		!complete {
		return fmt.Errorf("%w: committed incomplete manifest", ErrTransactionStateCorrupt)
	}
	return nil
}

// publish transfers only the verified indexes. All scan scratch and borrowed
// views stay behind.
func (t *transactionImageScanner) publish(result *scannedTransactions) {
	result.intents = t.intents
	result.intentKeys = t.intentKeys
	prepared := make([]hlc.Timestamp, 0, max(t.controls.len(), 16))
	for i := range t.controls.slots {
		if !t.controls.slots[i].used {
			continue
		}
		summary := t.controls.slots[i].val
		if targetHoldsClosure(summary.control) {
			prepared = append(prepared, summary.control.PrepareTimestamp)
		}
	}
	result.prepared = prepared
	result.retired = t.retired
}

func transactionControlActive(control TransactionControl) bool {
	if control.Role == distributedtxn.ReplicatedRoleCoordinator {
		return distributedtxn.CoordinatorState(control.State) != distributedtxn.CoordinatorRetired
	}
	return distributedtxn.TargetState(control.State) != distributedtxn.TargetReleased
}

var errTransactionResidentOverflow = fmt.Errorf("%w: transaction resident byte overflow", ErrTransactionStateCorrupt)

func (t *transactionImageScanner) addResidentBytes(keyBytes, valueBytes int) error {
	size := uint64(keyBytes) + uint64(valueBytes)
	if t.residentBytes > math.MaxUint64-size {
		return errTransactionResidentOverflow
	}
	t.residentBytes += size
	return nil
}
