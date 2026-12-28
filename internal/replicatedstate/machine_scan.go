package replicatedstate

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/internal/routegate"
	"github.com/thesyncim/vibedb/store/durable"
)

func rsMix64(x uint64) uint64 {
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}

func rsBytesHash(b []byte) uint64 {
	var h uint64 = 14695981039346656037
	for len(b) >= 8 {
		h ^= binary.LittleEndian.Uint64(b)
		h *= 1099511628211
		b = b[8:]
	}
	for _, c := range b {
		h ^= uint64(c)
		h *= 1099511628211
	}
	return rsMix64(h)
}

func rsSHA256Hash(k [sha256.Size]byte) uint64 {
	return rsMix64(binary.LittleEndian.Uint64(k[0:8]) ^
		binary.LittleEndian.Uint64(k[8:16])*0x9e3779b97f4a7c15 ^
		binary.LittleEndian.Uint64(k[16:24])*0xbf58476d1ce4e5b9 ^
		binary.LittleEndian.Uint64(k[24:32])*0x94d049bb133111eb)
}

func rsFenceKeyHash(k [18]byte) uint64 {
	return rsBytesHash(k[:])
}

func rsTxControlKeyHash(k [transactionControlStorageKeyBytes]byte) uint64 {
	return rsBytesHash(k[:])
}

func rsIntentIDHash(k transactionIntentIdentity) uint64 {
	return rsMix64(uint64(k.relation)*0x9e3779b97f4a7c15 ^ rsSHA256Hash(k.digest))
}

func rsScannedTxnKeyHash(k scannedTransactionKey) uint64 {
	h := uint64(k.role)*0x9e3779b97f4a7c15 ^ rsBytesHash(k.id[:])
	return rsMix64(h)
}

func rsPinIDHash(k executionpin.PinID) uint64 {
	return rsBytesHash(k[:])
}

func rsNextPow2(n int) int {
	size := 16
	for size < n {
		size <<= 1
	}
	return size
}

type rsFlatSlot[K comparable, V any] struct {
	key  K
	val  V
	used bool
}

// rsFlatTable is a flat, open-addressed hash table with Knuth Algorithm R
// backward-shift deletion. No function pointer is stored on the struct, so
// pointer-free K and V keep backing slices on noscan spans.
type rsFlatTable[K comparable, V any] struct {
	slots []rsFlatSlot[K, V]
	n     int
}

func (t *rsFlatTable[K, V]) len() int {
	if t == nil {
		return 0
	}
	return t.n
}

func (t *rsFlatTable[K, V]) initCap(capHint int) {
	if capHint <= 0 {
		return
	}
	t.slots = make([]rsFlatSlot[K, V], rsNextPow2(capHint*2))
	t.n = 0
}

func (t *rsFlatTable[K, V]) grow(newCap int, hashFn func(K) uint64) {
	old := t.slots
	t.slots = make([]rsFlatSlot[K, V], newCap)
	mask := uint64(newCap - 1)
	for i := range old {
		if !old[i].used {
			continue
		}
		pos := hashFn(old[i].key) & mask
		for t.slots[pos].used {
			pos = (pos + 1) & mask
		}
		t.slots[pos] = old[i]
	}
}

func (t *rsFlatTable[K, V]) lookupSlot(key K, hashFn func(K) uint64) int {
	if len(t.slots) == 0 {
		return -1
	}
	mask := uint64(len(t.slots) - 1)
	pos := hashFn(key) & mask
	for {
		s := &t.slots[pos]
		if !s.used {
			return -1
		}
		if s.key == key {
			return int(pos)
		}
		pos = (pos + 1) & mask
	}
}

func (t *rsFlatTable[K, V]) get(key K, hashFn func(K) uint64) (V, bool) {
	if pos := t.lookupSlot(key, hashFn); pos >= 0 {
		return t.slots[pos].val, true
	}
	var zero V
	return zero, false
}

func (t *rsFlatTable[K, V]) getOrZero(key K, hashFn func(K) uint64) V {
	v, _ := t.get(key, hashFn)
	return v
}

func (t *rsFlatTable[K, V]) has(key K, hashFn func(K) uint64) bool {
	return t.lookupSlot(key, hashFn) >= 0
}

func (t *rsFlatTable[K, V]) set(key K, val V, hashFn func(K) uint64) {
	if len(t.slots) == 0 {
		t.slots = make([]rsFlatSlot[K, V], 16)
	} else if (t.n+1)*2 > len(t.slots) {
		t.grow(len(t.slots)*2, hashFn)
	}
	mask := uint64(len(t.slots) - 1)
	pos := hashFn(key) & mask
	for {
		s := &t.slots[pos]
		if !s.used {
			s.key = key
			s.val = val
			s.used = true
			t.n++
			return
		}
		if s.key == key {
			s.val = val
			return
		}
		pos = (pos + 1) & mask
	}
}

func (t *rsFlatTable[K, V]) delete(key K, hashFn func(K) uint64) bool {
	if t.n == 0 || len(t.slots) == 0 {
		return false
	}
	mask := uint64(len(t.slots) - 1)
	pos := hashFn(key) & mask
	for {
		s := &t.slots[pos]
		if !s.used {
			return false
		}
		if s.key == key {
			break
		}
		pos = (pos + 1) & mask
	}
	t.n--
	i := pos
	j := i
	for {
		j = (j + 1) & mask
		if !t.slots[j].used {
			break
		}
		k := hashFn(t.slots[j].key) & mask
		if i <= j {
			if i < k && k <= j {
				continue
			}
		} else {
			if i < k || k <= j {
				continue
			}
		}
		t.slots[i] = t.slots[j]
		i = j
	}
	var zero rsFlatSlot[K, V]
	t.slots[i] = zero
	return true
}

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
			pins.records.initCap(int(state.ActiveExecutionPinCount))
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
			summary, known := sessions.headers.get(record.SessionDigest, rsSHA256Hash)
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
		if sessions.headers.len() != 0 || sessions.slots != 0 || sessions.bindings != 0 || routeGateHeadPresent ||
			len(routeGateRecords) != 0 || routeGateResultCount != 0 {
			return State{}, false, nil, fmt.Errorf("%w: rows without state", ErrStateCorrupt)
		}
		gate, gateOK := routegate.NewMachine(1, routeGateMaxRecords)
		if !gateOK {
			return State{}, false, nil, ErrInvalidOptions
		}
		return State{}, false, gate, nil
	}

	if err := sessions.checkCounts(&state, &pins.records); err != nil {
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
