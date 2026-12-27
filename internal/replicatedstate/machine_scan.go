package replicatedstate

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"math"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/internal/routegate"
	"github.com/thesyncim/vibedb/store/durable"
)

// scanSystemSnapshot verifies the hidden image in one ordered pass. Counts
// in the returned state have been checked against the rows. Only an opening
// machine requests ownership of the rebuilt transaction indexes.
func scanSystemSnapshot(
	snapshot *durable.Snapshot, options *Options, routeGateMaxRecords uint64, result *scannedTransactions,
) (State, bool, *routegate.Machine, error) {
	var state State
	var statePresent bool
	var sessions sessionImageScanner
	var pins executionPinImageScanner
	var transactions transactionImageScanner
	var splitActivation *SplitCaptureActivation
	var routeGateStatus routegate.Status
	var routeGateHeadPresent, importingLedger bool
	var routeGateRecords []routegate.PinRecord
	var routeGateResultCount uint64

	maxSessions, retryWindow := options.MaxSessions, options.RetryWindow
	requestLedgerRange := options.RequestLedgerRange
	resumeLedger := result != nil && options.ResumeLedgerBootstrap
	ledgerScan := newRequestLedgerImageScanner(
		options.RequestLedgerCapacityBytes, options.RequestLedgerCleanupReserveBytes, requestLedgerRange,
	)
	ledgerScan.snapshot = snapshot
	err := snapshot.RangeRaw(func(key, value []byte) error {
		switch {
		case bytes.Equal(key, stateKey):
			if statePresent {
				return fmt.Errorf("%w: duplicate state row", ErrStateCorrupt)
			}
			var err error
			state, err = OpenState(value)
			if err != nil {
				return err
			}
			if state.SessionCount > maxSessions || state.AuthorityBindingCount != state.SessionCount ||
				retryWindow == 0 ||
				state.SessionSlotCount > state.SessionCount*uint64(retryWindow) {
				return fmt.Errorf("%w: bounded session counts", ErrStateCorrupt)
			}
			if state.TransactionControlCount > MaxRetainedTransactions {
				return fmt.Errorf("%w: bounded transaction count", ErrStateCorrupt)
			}
			if state.SessionCount > math.MaxInt32/16 {
				return fmt.Errorf("%w: tenant arena bound", ErrSessionCorrupt)
			}
			if state.TransactionResidentBytes > math.MaxInt32 {
				return fmt.Errorf("%w: transaction resident reopen arena", ErrTransactionStateCorrupt)
			}

			statePresent = true
			sessions.init(&state)
			transactions.init(&state)
			pins.records = make(map[executionpin.PinID]*scannedExecutionPin, int(state.ActiveExecutionPinCount))
			return nil

		case len(key) == 18 && bytes.Equal(key[:2], sessionFencePrefix[:]):
			if !statePresent {
				return ErrSessionCorrupt
			}
			return sessions.observeFence(&state, key, value)
		case isExecutionSessionLapseKey(key):
			if !statePresent {
				return fmt.Errorf("%w: execution-session lapse row", ErrSessionCorrupt)
			}
			return sessions.observeLapse(&state, key, value)
		case len(key) == 1+sha256.Size && key[0] == 1:
			if !statePresent {
				return fmt.Errorf("%w: session before state", ErrSessionCorrupt)
			}
			return sessions.observeHeader(&state, key, value, maxSessions, retryWindow)
		case len(key) == 1+sha256.Size+2 && key[0] == 2:
			if !statePresent {
				return fmt.Errorf("%w: slot before state", ErrSessionCorrupt)
			}
			return sessions.observeSlot(&state, key, value)
		case len(key) == 1+sha256.Size && key[0] == 3:
			if !statePresent {
				return fmt.Errorf("%w: authority binding before state", ErrSessionCorrupt)
			}
			return sessions.observeBinding(key, value, maxSessions)

		case bytes.Equal(key, routeGateHeadKey):
			if !statePresent || routeGateHeadPresent || routeGateMaxRecords == 0 {
				return fmt.Errorf("%w: route-gate head", ErrStateCorrupt)
			}
			var headErr error
			routeGateStatus, headErr = routegate.OpenHead(value)
			if headErr != nil || routeGateStatus.RetainedRecords > routeGateMaxRecords ||
				routeGateStatus.RetainedRecords > math.MaxInt32 {
				return errors.Join(headErr, fmt.Errorf("%w: route-gate head", ErrStateCorrupt))
			}
			routeGateRecords = make([]routegate.PinRecord, 0, int(routeGateStatus.RetainedRecords))
			// A private import gate sorts before every ledger key. The owner
			// cannot serve this root. Its authenticated prefix is verified on
			// resume before any additional rows are installed.
			importingLedger = ledgerImportActive(routeGateStatus)
			if importingLedger && (!resumeLedger || !requestLedgerRange.enabled() ||
				state.Applied != 1 || state.LastKind != RecordStaticSnapshot || stateHasRequestLedger(state)) {
				return ErrLedgerImportPending
			}
			routeGateHeadPresent = true
			return nil

		case len(key) == routeGatePinKeyBytes && key[0] == routeGatePinPrefix:
			if !statePresent || !routeGateHeadPresent ||
				uint64(len(routeGateRecords)) >= routeGateStatus.RetainedRecords {
				return fmt.Errorf("%w: route-gate pin", ErrStateCorrupt)
			}
			var identity routegate.Identity
			copy(identity[:], key[1:])
			record, pinErr := routegate.OpenStoredPin(identity, value)
			want, keyErr := routeGatePinStorageKey(identity)
			if pinErr != nil || keyErr != nil || !bytes.Equal(key, want[:]) {
				return errors.Join(pinErr, keyErr, fmt.Errorf("%w: route-gate pin", ErrStateCorrupt))
			}
			routeGateRecords = append(routeGateRecords, record)
			return nil

		case len(key) == routeGateResultKeyBytes && key[0] == routeGateResultPrefix:
			if !statePresent {
				return fmt.Errorf("%w: route-gate result", ErrStateCorrupt)
			}
			record, resultErr := openRouteGateResult(value)
			want, keyErr := routeGateResultStorageKey(record.SessionDigest, record.Slot)
			if resultErr != nil || keyErr != nil || !bytes.Equal(key, want[:]) {
				return errors.Join(resultErr, keyErr, fmt.Errorf("%w: route-gate result", ErrStateCorrupt))
			}
			summary, known := sessions.headers[record.SessionDigest]
			if !known || !summary.bindingSeen || summary.bindingClass != summary.authorityClass {
				return fmt.Errorf("%w: unbound route-gate result", ErrStateCorrupt)
			}
			routeGateResultCount++
			return nil

		case len(key) == transactionControlStorageKeyBytes && key[0] == transactionControlPrefix:
			if !statePresent {
				return fmt.Errorf("%w: transaction control before state", ErrTransactionStateCorrupt)
			}
			return transactions.observeControl(&state, key, value)
		case len(key) == transactionPayloadStorageKeyBytes && key[0] == transactionPayloadPrefix:
			if !statePresent {
				return ErrTransactionStateCorrupt
			}
			return transactions.observePayload(key, value)
		case len(key) == transactionManifestKeyBytes && key[0] == transactionManifestPrefix:
			if !statePresent {
				return ErrTransactionStateCorrupt
			}
			return transactions.observeManifestPage(key, value)
		case isTransactionMutationStorageKey(key):
			if !statePresent {
				return ErrTransactionStateCorrupt
			}
			return transactions.observeMutation(key, value)
		case isTransactionIntentStorageKey(key):
			if !statePresent {
				return ErrTransactionStateCorrupt
			}
			return transactions.observeIntent(key, value)

		case importingLedger && requestLedgerRange.ownsLedgerKey(key):
			return nil
		case len(key) >= requestledger.FixedStorageKeyBytes && key[0] == requestledger.StoragePrefix:
			if !statePresent {
				return fmt.Errorf("%w: request ledger row before state", ErrStateCorrupt)
			}
			return ledgerScan.observe(key, value)

		case len(key) == requestledger.PlanningExpiryKeyBytes && key[0] == requestledger.PlanningExpiryStoragePrefix:
			if !statePresent {
				return fmt.Errorf("%w: request ledger planning expiry before state", ErrStateCorrupt)
			}
			return ledgerScan.observePlanningExpiry(key, value)

		case len(key) == requestledger.IssuerHighwaterKeyBytes && key[0] == requestledger.IssuerHighwaterStoragePrefix:
			if !statePresent {
				return fmt.Errorf("%w: request ledger issuer high-water before state", ErrStateCorrupt)
			}
			return ledgerScan.observeIssuerHighwater(key, value)

		case len(key) == requestledger.IssuerSequenceKeyBytes && key[0] == requestledger.IssuerSequenceStoragePrefix:
			if !statePresent {
				return fmt.Errorf("%w: request ledger issuer sequence before state", ErrStateCorrupt)
			}
			return ledgerScan.observeIssuerSequence(key, value)

		case len(key) == requestledger.OpenRequestKeyBytes && key[0] == requestledger.OpenRequestStoragePrefix:
			if !statePresent {
				return fmt.Errorf("%w: request ledger open-request index before state", ErrStateCorrupt)
			}
			return ledgerScan.observeOpenRequest(key, value)

		case len(key) == executionPinRecordStorageKeyBytes && key[0] == executionPinRecordPrefix:
			if !statePresent {
				return ErrExecutionPinStateCorrupt
			}
			return pins.observeRecord(&state, key, value)
		case len(key) == executionPinActiveStorageKeyBytes && key[0] == executionPinActivePrefix:
			if !statePresent {
				return ErrExecutionPinStateCorrupt
			}
			return pins.observeActive(key, value)

		case bytes.Equal(key, manifestOverlayKey[:]):
			// The overlay is uncounted, like the split-capture activation;
			// OpenBundle authenticates it against the state.
			if !statePresent {
				return fmt.Errorf("%w: manifest overlay before state", ErrStateCorrupt)
			}
			if _, openErr := openManifestOverlay(value); openErr != nil {
				return errors.Join(openErr, ErrStateCorrupt)
			}
			return nil

		case bytes.Equal(key, splitCaptureActivationKey[:]):
			if !statePresent || splitActivation != nil {
				return ErrSplitCaptureActivation
			}
			activation, openErr := openSplitCaptureActivation(value)
			if openErr != nil || activation.Applied > state.Applied {
				return errors.Join(openErr, ErrSplitCaptureActivation)
			}
			splitActivation = &activation
			return nil

		default:
			return fmt.Errorf("%w: unknown system key", ErrSessionCorrupt)
		}
	})
	if err != nil {
		return State{}, false, nil, err
	}
	if err := transactions.paged.finishPaged(transactions.scratch); err != nil {
		return State{}, false, nil, err
	}
	if err := transactions.packed.finishPacked(transactions.scratch); err != nil {
		return State{}, false, nil, err
	}
	if err := ledgerScan.finish(state); err != nil {
		return State{}, false, nil, err
	}
	if state.LastKind == RecordStaticSnapshot && state.RequestLedgerReservedBytes != 0 {
		d := routeGateStatus.Drain
		if ledgerScan.actualOpenRequests != 0 || !routeGateHeadPresent || d.State != routegate.DrainReleased ||
			string(d.Identity[:8]) != ledgerRootDomain || d.Binding != routegate.Binding(SplitCaptureBindingDigest(state.Binding)) {
			return State{}, false, nil, fmt.Errorf("%w: unauthenticated ledger reservation", ErrStateCorrupt)
		}
	}
	if !statePresent {
		if len(sessions.headers) != 0 || sessions.slots != 0 || sessions.bindings != 0 || routeGateHeadPresent ||
			len(routeGateRecords) != 0 || routeGateResultCount != 0 {
			return State{}, false, nil, fmt.Errorf("%w: rows without state", ErrStateCorrupt)
		}
		gate, gateOK := routegate.NewMachine(1, routeGateMaxRecords)
		if !gateOK {
			return State{}, false, nil, ErrInvalidOptions
		}
		return State{}, false, gate, nil
	}

	if err := sessions.checkCounts(&state, pins.records); err != nil {
		return State{}, false, nil, err
	}
	if routeGateResultCount > sessions.bindings*uint64(retryWindow) {
		return State{}, false, nil, fmt.Errorf("%w: route-gate result bound", ErrStateCorrupt)
	}
	var openedRouteGate *routegate.Machine
	if routeGateHeadPresent {
		var restoreErr error
		openedRouteGate, restoreErr = routegate.RestoreMachine(
			routeGateStatus, routeGateMaxRecords, routeGateRecords,
		)
		if restoreErr != nil {
			return State{}, false, nil, errors.Join(restoreErr, ErrStateCorrupt)
		}
	} else {
		var ok bool
		openedRouteGate, ok = routegate.NewMachine(1, routeGateMaxRecords)
		if !ok || len(routeGateRecords) != 0 || routeGateResultCount != 0 {
			return State{}, false, nil, ErrStateCorrupt
		}
	}

	if err := sessions.checkRings(); err != nil {
		return State{}, false, nil, err
	}
	if err := transactions.checkCounts(&state); err != nil {
		return State{}, false, nil, err
	}
	if err := pins.finish(&state); err != nil {
		return State{}, false, nil, err
	}
	if err := transactions.checkControls(); err != nil {
		return State{}, false, nil, err
	}
	if result != nil {
		transactions.publish(result)
		result.activation = splitActivation
	}
	return state, true, openedRouteGate, nil
}

func isTransactionMutationStorageKey(key []byte) bool {
	return (len(key) == transactionRelationPayloadKeyBytes ||
		len(key) == transactionPagedRelationPayloadKeyBytes) && key[0] == transactionMutationPrefix
}
