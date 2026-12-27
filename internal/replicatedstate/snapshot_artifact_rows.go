package replicatedstate

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/internal/routegate"
)

// Only a candidate cursor is advanced. Each row borrows the payload until
// the visitor returns. The copied key survives the next chunk read.
func (c *SnapshotArtifactCursor) consumeRows(
	chunk snapshotArtifactChunk, payload []byte,
	visit func(collection SnapshotArtifactTable, key, value []byte) error,
	transactionScratch *transactionManifestScratch, hashScratch *snapshotSHA256Scratch,
) error {
	cursor := 0
	maxValueBytes := snapshotArtifactMaxValueBytes(chunk.Table)
	for row := uint64(0); row < chunk.Rows; row++ {
		if cursor > len(payload)-snapshotArtifactRowHeaderBytes {
			return fmt.Errorf("%w: truncated row header", ErrSnapshotArtifact)
		}
		keyBytes := uint64(binary.LittleEndian.Uint32(payload[cursor : cursor+4]))
		valueBytes := uint64(binary.LittleEndian.Uint32(payload[cursor+4 : cursor+8]))
		cursor += snapshotArtifactRowHeaderBytes
		if keyBytes == 0 || keyBytes > replication.MaxMutationKeyBytes ||
			valueBytes == 0 || valueBytes > maxValueBytes ||
			keyBytes+valueBytes > uint64(len(payload)-cursor) {
			return fmt.Errorf("%w: row bounds", ErrSnapshotArtifactBound)
		}
		keyEnd := cursor + int(keyBytes)
		valueEnd := keyEnd + int(valueBytes)
		key, value := payload[cursor:keyEnd], payload[keyEnd:valueEnd]
		cursor = valueEnd
		if c.previousKeyBytes != 0 && bytes.Compare(c.previousKey[:c.previousKeyBytes], key) >= 0 {
			return fmt.Errorf("%w: rows not strictly ordered", ErrSnapshotArtifact)
		}
		copy(c.previousKey[:], key)
		c.previousKeyBytes = uint16(len(key))
		if chunk.Table == SnapshotArtifactSystem {
			if bytes.Equal(key, stateKey) {
				if c.stateRowSeen || !bytes.Equal(value, c.expectedStateDocument) {
					return fmt.Errorf("%w: hidden state row", ErrSnapshotArtifact)
				}
				c.stateRowSeen = true
			} else if err := c.validateSystemRow(key, value, transactionScratch); err != nil {
				return err
			}
		} else if chunk.Table == SnapshotArtifactCapture {
			c.captureImageDigest = hashScratch.captureNext(c.captureImageDigest, key, value)
		}
		if visit != nil {
			if err := visit(chunk.Table, key, value); err != nil {
				return err
			}
		}
	}
	if cursor != len(payload) {
		return fmt.Errorf("%w: trailing chunk payload", ErrSnapshotArtifact)
	}
	if chunk.Table == SnapshotArtifactSystem && !c.stateRowSeen {
		return fmt.Errorf("%w: first system chunk omits hidden state", ErrSnapshotArtifact)
	}
	return nil
}

func (c *SnapshotArtifactCursor) validateSystemRow(
	key, value []byte, transactionScratch *transactionManifestScratch,
) error {
	extra := false
	switch {
	case len(key) == 18 && bytes.Equal(key[:2], sessionFencePrefix[:]):
		fence, err := openSessionFence(value)
		want := sessionFenceKey(fence.routing, fence.generation)
		if err != nil || !bytes.Equal(key, want[:]) {
			return errors.Join(err,
				fmt.Errorf("%w: historical session fence", ErrSnapshotArtifact))
		}
	case isExecutionSessionLapseKey(key):
		// The state counts lapse rows; the opened candidate matches
		// each to its session header.
		if _, _, _, err := openExecutionSessionLapseRow(key, value); err != nil {
			return errors.Join(err,
				fmt.Errorf("%w: execution-session lapse row", ErrSnapshotArtifact))
		}
	case len(key) == sha256.Size+1 && key[0] == 1, len(key) == sha256.Size+3 && key[0] == 2:
		// Reopen checks the session and slot values against one another.
		return nil
	case len(key) == sha256.Size+1 && key[0] == 3:
		view, err := OpenAuthorityBinding(value)
		want := AuthorityBindingStorageKey(view.Digest)
		if err != nil || !bytes.Equal(key, want[:]) {
			return fmt.Errorf("%w: hidden authority binding: %v",
				ErrSnapshotArtifact, err)
		}
	case bytes.Equal(key, routeGateHeadKey):
		if _, err := routegate.OpenHead(value); err != nil {
			return errors.Join(err,
				fmt.Errorf("%w: route-gate head", ErrSnapshotArtifact))
		}
		extra = true
	case len(key) == routeGatePinKeyBytes && key[0] == routeGatePinPrefix:
		var identity routegate.Identity
		copy(identity[:], key[1:])
		_, err := routegate.OpenStoredPin(identity, value)
		want, keyErr := routeGatePinStorageKey(identity)
		if err != nil || keyErr != nil || !bytes.Equal(key, want[:]) {
			return errors.Join(err, keyErr,
				fmt.Errorf("%w: route-gate pin", ErrSnapshotArtifact))
		}
		extra = true
	case len(key) == routeGateResultKeyBytes && key[0] == routeGateResultPrefix:
		view, err := openRouteGateResult(value)
		want, keyErr := routeGateResultStorageKey(view.SessionDigest, view.Slot)
		if err != nil || keyErr != nil || !bytes.Equal(key, want[:]) {
			return errors.Join(err, keyErr,
				fmt.Errorf("%w: route-gate result", ErrSnapshotArtifact))
		}
		extra = true
	case len(key) == transactionControlStorageKeyBytes && key[0] == transactionControlPrefix:
		var scopes [distributedtxn.MaxIntentScopes]distributedtxn.IntentScope
		view, err := OpenTransactionControlInto(value, scopes[:])
		want, keyErr := view.StorageKey()
		if err != nil || keyErr != nil || !bytes.Equal(key, want[:]) {
			return errors.Join(err, keyErr,
				fmt.Errorf("%w: transaction control", ErrSnapshotArtifact))
		}
	case len(key) == transactionPayloadStorageKeyBytes && key[0] == transactionPayloadPrefix:
		view, err := OpenTransactionCoordinatorPayload(value)
		want, keyErr := view.StorageKey()
		if err != nil || keyErr != nil || !bytes.Equal(key, want[:]) {
			return errors.Join(err, keyErr,
				fmt.Errorf("%w: transaction payload", ErrSnapshotArtifact))
		}
	case len(key) == transactionManifestKeyBytes && key[0] == transactionManifestPrefix:
		if len(value) < transactionManifestHeaderBytes+recordChecksumLen {
			return fmt.Errorf("%w: transaction manifest", ErrSnapshotArtifact)
		}
		count := int(binary.LittleEndian.Uint32(value[32:36]))
		if count <= 0 || count > distributedtxn.MaxManifestPageTargets {
			return fmt.Errorf("%w: transaction manifest count", ErrSnapshotArtifact)
		}
		if transactionScratch == nil {
			return fmt.Errorf("%w: missing transaction scratch", ErrSnapshotArtifact)
		}
		transactionScratch.prepare()
		view, err := OpenTransactionManifestPageInto(value, transactionScratch.targets, transactionScratch.identities)
		want, keyErr := view.StorageKey()
		if err != nil || keyErr != nil || !bytes.Equal(key, want[:]) {
			return errors.Join(err, keyErr,
				fmt.Errorf("%w: transaction manifest", ErrSnapshotArtifact))
		}
	case isTransactionMutationStorageKey(key):
		view, err := OpenTransactionRelationPayload(value)
		want, n, keyErr := view.RowKey()
		if err != nil || keyErr != nil || !bytes.Equal(key, want[:n]) {
			return errors.Join(err, keyErr,
				fmt.Errorf("%w: transaction mutation", ErrSnapshotArtifact))
		}
	case isTransactionIntentStorageKey(key):
		view, err := OpenTransactionIntent(value)
		want, keyErr := view.StorageKey()
		if err != nil || keyErr != nil || !bytes.Equal(key, want[:]) {
			return errors.Join(err, keyErr,
				fmt.Errorf("%w: transaction intent", ErrSnapshotArtifact))
		}
	case len(key) >= requestledger.FixedStorageKeyBytes && key[0] == requestledger.StoragePrefix:
		if err := validateSnapshotRequestLedgerRow(key, value); err != nil {
			return fmt.Errorf("%w: request ledger row: %v", ErrSnapshotArtifact, err)
		}
	case len(key) == requestledger.PlanningExpiryKeyBytes && key[0] == requestledger.PlanningExpiryStoragePrefix:
		index, home, digest, keyErr := requestledger.OpenPlanningExpiryKey(key)
		record, recordErr := requestledger.OpenPlanningExpiryIndex(value)
		if keyErr != nil || recordErr != nil || record.ExpiryAppliedIndex != index ||
			record.Home != home || record.KeyDigest != digest {
			return errors.Join(keyErr, recordErr,
				fmt.Errorf("%w: request ledger planning expiry", ErrSnapshotArtifact))
		}
	case len(key) == requestledger.IssuerHighwaterKeyBytes && key[0] == requestledger.IssuerHighwaterStoragePrefix:
		home, issuer, keyErr := requestledger.OpenIssuerHighwaterKey(key)
		record, recordErr := requestledger.OpenIssuerHighwater(value)
		if keyErr != nil || recordErr != nil || record.Home != home || record.IssuerDigest != issuer {
			return errors.Join(keyErr, recordErr,
				fmt.Errorf("%w: request ledger issuer high-water", ErrSnapshotArtifact))
		}
	case len(key) == requestledger.IssuerSequenceKeyBytes && key[0] == requestledger.IssuerSequenceStoragePrefix:
		home, issuer, ordinal, keyErr := requestledger.OpenIssuerSequenceKey(key)
		record, recordErr := requestledger.OpenIssuerSequence(value)
		if keyErr != nil || recordErr != nil || record.Home != home ||
			record.IssuerDigest != issuer || record.Sequence != ordinal {
			return errors.Join(keyErr, recordErr,
				fmt.Errorf("%w: request ledger issuer sequence", ErrSnapshotArtifact))
		}
	case len(key) == requestledger.OpenRequestKeyBytes && key[0] == requestledger.OpenRequestStoragePrefix:
		if _, _, keyErr := requestledger.OpenOpenRequestKey(key); keyErr != nil ||
			!requestledger.ValidOpenRequestValue(value) {
			return errors.Join(keyErr,
				fmt.Errorf("%w: request ledger open-request index", ErrSnapshotArtifact))
		}
	case len(key) == executionPinRecordStorageKeyBytes && key[0] == executionPinRecordPrefix:
		record, err := executionpin.OpenRecord(value)
		want := executionPinRecordStorageKey(record.PinID)
		if err != nil || !bytes.Equal(key, want[:]) || record.Status != executionpin.StatusActive {
			return errors.Join(err,
				fmt.Errorf("%w: execution-pin record", ErrSnapshotArtifact))
		}
	case len(key) == executionPinActiveStorageKeyBytes && key[0] == executionPinActivePrefix:
		if len(value) != executionPinActiveValueBytes {
			return fmt.Errorf("%w: execution-pin active index", ErrSnapshotArtifact)
		}
	case bytes.Equal(key, manifestOverlayKey[:]):
		// The opened candidate authenticates the overlay against its
		// state and derives the published manifest from it.
		if _, err := openManifestOverlay(value); err != nil {
			return errors.Join(err,
				fmt.Errorf("%w: manifest overlay", ErrSnapshotArtifact))
		}
		extra = true
	case bytes.Equal(key, splitCaptureActivationKey[:]):
		// The opened candidate re-validates the row against its state
		// and reattaches the capture through TransitionCaptureFactory.
		// Like route-gate rows, the state document does not count it;
		// it is tallied as uncounted, wherever it sorts.
		if _, err := openSplitCaptureActivation(value); err != nil {
			return errors.Join(err,
				fmt.Errorf("%w: split capture activation", ErrSnapshotArtifact))
		}
		extra = true
	default:
		return fmt.Errorf("%w: hidden system key", ErrSnapshotArtifact)
	}
	if extra {
		if c.uncountedSystemRows == math.MaxUint64 {
			return fmt.Errorf("%w: uncounted system row count", ErrSnapshotArtifactBound)
		}
		c.uncountedSystemRows++
	}
	return nil
}

func validateSnapshotRequestLedgerRow(key, value []byte) error {
	view, err := requestledger.OpenStorageKey(key)
	if err != nil {
		return err
	}
	switch view.Kind {
	case requestledger.StorageHead:
		record, openErr := requestledger.OpenHead(value)
		if openErr != nil || record.KeyDigest != view.Key {
			return errors.Join(openErr, ErrStateCorrupt)
		}
		home, homeErr := requestledger.Home(record.Key)
		if homeErr != nil || home != view.Home {
			return errors.Join(homeErr, ErrStateCorrupt)
		}
	case requestledger.StoragePlanPage:
		record, openErr := requestledger.OpenPlanPage(value)
		if openErr != nil || record.KeyDigest != view.Key || record.Ordinal != view.Ordinal {
			return errors.Join(openErr, ErrStateCorrupt)
		}
	case requestledger.StoragePending:
		var scratch [requestledger.MaxPendingWaveSteps]requestledger.StepRef
		record, openErr := requestledger.OpenPendingWaveInto(value, scratch[:])
		if openErr != nil || record.Key() != view.Key {
			return errors.Join(openErr, ErrStateCorrupt)
		}
	case requestledger.StorageContinuation:
		record, openErr := requestledger.OpenContinuation(value)
		if openErr != nil || record.KeyDigest != view.Key {
			return errors.Join(openErr, ErrStateCorrupt)
		}
	case requestledger.StorageTerminal:
		record, openErr := requestledger.OpenTerminal(value)
		if openErr != nil || record.KeyDigest != view.Key {
			return errors.Join(openErr, ErrStateCorrupt)
		}
	case requestledger.StorageAck:
		record, openErr := requestledger.OpenAck(value)
		if openErr != nil || record.KeyDigest != view.Key {
			return errors.Join(openErr, ErrStateCorrupt)
		}
		home, homeErr := requestledger.Home(record.Key)
		if homeErr != nil || home != view.Home {
			return errors.Join(homeErr, ErrStateCorrupt)
		}
	case requestledger.StoragePayloadChunk:
		record, openErr := requestledger.OpenPayloadChunk(value)
		if openErr != nil || record.KeyDigest != view.Key || record.ContentRoot != view.Content ||
			record.Ordinal != view.Ordinal {
			return errors.Join(openErr, ErrStateCorrupt)
		}
	case requestledger.StoragePayloadBuild:
		record, openErr := requestledger.OpenPayloadBuild(value)
		if openErr != nil || record.KeyDigest != view.Key {
			return errors.Join(openErr, ErrStateCorrupt)
		}
	case requestledger.StoragePrepared:
		record, openErr := requestledger.OpenPreparedTerminal(value)
		if openErr != nil || record.KeyDigest != view.Key {
			return errors.Join(openErr, ErrStateCorrupt)
		}
	case requestledger.StorageSchemaPin:
		record, openErr := requestledger.OpenSchemaPinRelease(value)
		if openErr != nil || record.KeyDigest != view.Key {
			return errors.Join(openErr, ErrStateCorrupt)
		}
	default:
		return ErrStateCorrupt
	}
	return nil
}
