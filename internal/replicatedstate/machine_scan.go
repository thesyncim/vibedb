package replicatedstate

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/internal/routegate"
	"github.com/thesyncim/vibedb/store/durable"
	"hash"
	"math"
	"slices"
)

type scannedSession struct {
	epoch               uint64
	highSequence        uint64
	leaseDeadline       int64
	physicalSlots       uint16
	retryWindow         uint16
	status              SessionStatus
	authorityClass      replication.CommandAuthorityClass
	tenantOffset        uint32
	tenantBytes         uint8
	clientID            replication.ID128
	seenSlots           uint16
	currentSlots        uint16
	latestSeen          bool
	latestResult        uint32
	orderedLastApplied  uint64
	wrappedFirstApplied uint64
	wrappedLastApplied  uint64
}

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

type scannedMutationKey struct {
	keyOffset  uint32
	keyBytes   uint32
	intentSeen bool
}

type scannedTransactionControl struct {
	control TransactionControl

	residentControl  uint64
	residentPayload  uint64
	residentManifest uint64
	residentMutation uint64
	residentIntent   uint64
	payloadRows      uint64
	intentRows       uint64
	payloadSeen      bool

	manifestDescriptor     distributedtxn.ManifestDescriptor
	manifestDescriptorSeen bool
	manifestNextPage       uint32
	manifestNextTarget     uint64
	manifestEncodedBytes   uint64
	manifestChain          distributedtxn.Digest
	manifestCreation       *scannedManifestCreation

	mutationRows uint64
	mutationKeys map[transactionIntentIdentity]scannedMutationKey

	// A paged target is verified in memory bounded by one page: its
	// relation rows and intents each fold into an order-independent multiset
	// digest of (relation, key hash) identities, and the two must agree.
	paged pagedTransactionScan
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

// Manifest payload rows retain only the fixed coordinator header. Its original
// creation digest also covers the canonical initial page pack, so retain this
// small owned header until the ordered page scan authenticates that prefix.
type scannedManifestCreation struct {
	coordinator   [distributedtxn.ReplicatedManifestCoordinatorRecordBytes]byte
	authenticated bool
}

type scannedTransactions struct {
	resumeLedgerBootstrap bool
	intents               map[transactionIntentIdentity]reopenedTransactionIntentOwner
	intentKeys            []byte
	activation            *SplitCaptureActivation
	// prepared lists the prepare timestamp of every prepared target.
	prepared []hlc.Timestamp
	// retired lists every terminal/retired TransactionControl for reclamation.
	retired []retiredTransactionEntry
}

type scannedExecutionPin struct {
	record     executionpin.Record
	digest     [sha256.Size]byte
	activeSeen bool
}

// checkExecutionPinHolders cross-checks the session headers and pin records
// one open scan collected, without reading the image again. A held
// execution session (one that dropped its lapse deadline) is named, at its
// epoch, by exactly one pin record, and a pin record whose holder session
// exists at the epoch it names names a held one. An applied pin slot's
// completion is rebuilt from the live record of the pin its session holds,
// so a held session without that record would poison the machine when a
// retry looks the slot up.
func checkExecutionPinHolders(
	sessions map[[sha256.Size]byte]scannedSession,
	pins map[executionpin.PinID]*scannedExecutionPin,
) error {
	held := func(summary scannedSession) bool {
		return summary.authorityClass == replication.CommandAuthorityExecutionSession &&
			summary.leaseDeadline == executionSessionHeldDeadline
	}
	var named map[[sha256.Size]byte]struct{}
	for _, pin := range pins {
		holder := [sha256.Size]byte(pin.record.HolderSession)
		if holder == ([sha256.Size]byte{}) {
			continue
		}
		summary, ok := sessions[holder]
		if !ok || summary.epoch != pin.record.HolderEpoch {
			continue
		}
		if !held(summary) {
			return fmt.Errorf("%w: pin record names a session that holds no pin", ErrExecutionPinStateCorrupt)
		}
		if named == nil {
			named = make(map[[sha256.Size]byte]struct{}, len(pins))
		}
		if _, duplicate := named[holder]; duplicate {
			return fmt.Errorf("%w: two pin records name one holder session", ErrExecutionPinStateCorrupt)
		}
		named[holder] = struct{}{}
	}
	for digest, summary := range sessions {
		if !held(summary) {
			continue
		}
		if _, ok := named[digest]; !ok {
			return fmt.Errorf("%w: held execution session without its pin record", ErrExecutionPinStateCorrupt)
		}
	}
	return nil
}

// scanSessionSystemSnapshot performs one ordered, bounded pass over the hidden
// image. It validates state, collision-verifiable session headers, and every
// compact physical ring slot before returning counts.
// Scratch space is proportional to session identities, never operation count.
func scanSessionSystemSnapshot(
	snapshot *durable.Snapshot,
	maxSessions uint64,
	retryWindow uint16,
	requestLedgerCapacity uint64,
	requestLedgerCleanup uint64,
	requestLedgerRange RequestLedgerRange,
	routeGateMaxRecords uint64,
	transactionResult ...*scannedTransactions,
) (State, bool, uint64, uint64, uint64, *routegate.Machine, error) {
	var state State
	var statePresent bool
	var sessionCount, slotCount, authorityCount uint64
	var sessions map[[sha256.Size]byte]scannedSession
	var authorities map[[sha256.Size]byte]replication.CommandAuthorityClass
	var knownSessionDigests map[[sha256.Size]byte]struct{}
	var routeGateStatus routegate.Status
	var routeGateHeadPresent, importingLedger bool
	var routeGateRecords []routegate.PinRecord
	var routeGateResultCount uint64
	// Lapse rows sort before the session headers they index; each is checked
	// against its header once the scan has seen every header.
	type scannedLapse struct {
		deadline int64
		digest   [sha256.Size]byte
		epoch    uint64
	}
	var lapses []scannedLapse
	var lapsingSessions uint64
	var activeIdentities map[[sha256.Size]byte][sha256.Size]byte
	var tenantArena []byte
	var sessionEpochs []uint64
	var transactionControls map[scannedTransactionKey]*scannedTransactionControl
	var retiredTransactionControlsList []retiredTransactionEntry
	var transactionControlCount, activeTransactionCount uint64
	var transactionPayloadRows, transactionIntentRows, transactionResidentBytes uint64
	var activeTransactionIntents map[transactionIntentIdentity]reopenedTransactionIntentOwner
	var transactionIntentKeys []byte
	var pagedTransactionIntentRows uint64
	var splitActivation *SplitCaptureActivation
	var historicalFences map[[18]byte]sessionFence
	var historicalSeen map[[18]byte]uint64
	var unfencedSlots uint64
	var transactionScopeScratch []distributedtxn.IntentScope
	var manifestTargetScratch []distributedtxn.TransactionTargetRef
	var manifestIdentityScratch []byte
	var manifestCreationControl *scannedTransactionControl
	var manifestCreationHash hash.Hash
	var mutationScanID distributedtxn.ID
	var mutationScanControl *scannedTransactionControl
	var mutationScanHash hash.Hash
	var mutationScanRelations uint16
	var mutationScanMutations uint64
	var mutationScanLastRelation replication.RelationID
	ledgerScan := newRequestLedgerImageScanner(
		requestLedgerCapacity, requestLedgerCleanup, requestLedgerRange,
	)
	ledgerScan.snapshot = snapshot
	var executionPinRecordCount, activeExecutionPinCount, executionPinResidentBytes uint64
	var activeExecutionPins map[executionpin.PinID]*scannedExecutionPin
	finishMutationScan := func() error {
		if mutationScanControl == nil {
			return nil
		}
		control := mutationScanControl.control
		if mutationScanRelations != control.PayloadRelationCount ||
			mutationScanMutations != control.PayloadCount {
			return fmt.Errorf("%w: packed relation row counts", ErrTransactionStateCorrupt)
		}
		var canonicalDigest [sha256.Size]byte
		_ = mutationScanHash.Sum(canonicalDigest[:0])
		var framing [8]byte
		binary.LittleEndian.PutUint16(framing[0:2], mutationScanRelations)
		if mutationScanRelations == 1 {
			binary.LittleEndian.PutUint16(framing[2:4], uint16(mutationScanLastRelation))
		}
		binary.LittleEndian.PutUint32(framing[4:8], uint32(mutationScanMutations))
		var material [len(scannedTransactionMutationDigestDomain) + 8 + sha256.Size]byte
		cursor := copy(material[:], scannedTransactionMutationDigestDomain[:])
		cursor += copy(material[cursor:], framing[:])
		copy(material[cursor:], canonicalDigest[:])
		if distributedtxn.Digest(sha256.Sum256(material[:])) != control.MutationDigest {
			return fmt.Errorf("%w: packed relation mutation digest", ErrTransactionStateCorrupt)
		}
		return nil
	}
	// A paged target's staged pages are authenticated in memory bounded by
	// one page: each page's mutation digest streams through two hashes (the
	// framing depends on the page's relation count, known at its end) and
	// folds into the page chain.
	var pagedScan *scannedTransactionControl
	var pagedPlain, pagedFramed hash.Hash
	var pagedChain distributedtxn.Digest
	var pagedRelations uint16
	var pagedMutations uint64
	var pagedLastRelation replication.RelationID
	finishPagedPage := func() {
		var framing [8]byte
		binary.LittleEndian.PutUint16(framing[0:2], pagedRelations)
		digest := pagedFramed
		if pagedRelations == 1 {
			binary.LittleEndian.PutUint16(framing[2:4], uint16(pagedLastRelation))
			digest = pagedPlain
		}
		binary.LittleEndian.PutUint32(framing[4:8], uint32(pagedMutations))
		var canonical [sha256.Size]byte
		_ = digest.Sum(canonical[:0])
		var material [len(scannedTransactionMutationDigestDomain) + 8 + sha256.Size]byte
		cursor := copy(material[:], scannedTransactionMutationDigestDomain[:])
		cursor += copy(material[cursor:], framing[:])
		copy(material[cursor:], canonical[:])
		pagedChain = distributedtxn.AdvanceTargetPageChain(
			pagedChain, pagedScan.paged.lastPage, sha256.Sum256(material[:]),
		)
		pagedPlain.Reset()
		pagedFramed.Reset()
		pagedRelations, pagedMutations, pagedLastRelation = 0, 0, 0
	}
	finishPagedScan := func() error {
		if pagedScan == nil {
			return nil
		}
		finishPagedPage()
		control := pagedScan.control
		pagedScan = nil
		// Only a target whose every page is still resident can be checked;
		// a release removes pages from the front.
		if control.PagesReleased != 0 {
			return nil
		}
		switch distributedtxn.TargetState(control.State) {
		case distributedtxn.TargetStaged:
			if control.PrepareResultCode == 0 && pagedChain != control.PageChain {
				return fmt.Errorf("%w: paged target page chain", ErrTransactionStateCorrupt)
			}
		case distributedtxn.TargetPrepared:
			if distributedtxn.FinishTargetPageChain(pagedChain, control.PagesStaged) != control.MutationDigest {
				return fmt.Errorf("%w: paged target page root", ErrTransactionStateCorrupt)
			}
		}
		return nil
	}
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
			statePresent = true
			historicalFences = make(map[[18]byte]sessionFence, int(state.HistoricalFenceCount))
			historicalSeen = make(map[[18]byte]uint64, int(state.HistoricalFenceCount))
			if state.TransactionControlCount > MaxRetainedTransactions {
				return fmt.Errorf("%w: bounded transaction count", ErrStateCorrupt)
			}
			sessions = make(map[[sha256.Size]byte]scannedSession, int(state.SessionCount))
			authorities = make(map[[sha256.Size]byte]replication.CommandAuthorityClass,
				int(state.AuthorityBindingCount))
			knownSessionDigests = make(map[[sha256.Size]byte]struct{},
				int(state.AuthorityBindingCount))
			activeIdentities = make(map[[sha256.Size]byte][sha256.Size]byte, int(state.SessionCount))
			if state.SessionCount > math.MaxInt32/16 {
				return fmt.Errorf("%w: tenant arena bound", ErrSessionCorrupt)
			}
			initialTenantBytes := state.SessionCount * 16
			tenantArena = make([]byte, 0, int(initialTenantBytes))
			sessionEpochs = make([]uint64, 0, int(state.SessionCount))
			transactionControls = make(map[scannedTransactionKey]*scannedTransactionControl,
				int(state.ActiveTransactionCount))
			activeTransactionIntents = make(map[transactionIntentIdentity]reopenedTransactionIntentOwner,
				int(state.TransactionIntentRows))
			activeExecutionPins = make(map[executionpin.PinID]*scannedExecutionPin,
				int(state.ActiveExecutionPinCount))
			if state.TransactionResidentBytes > math.MaxInt32 {
				return fmt.Errorf("%w: transaction resident reopen arena", ErrTransactionStateCorrupt)
			}
			transactionIntentKeys = make([]byte, 0, min(int(state.TransactionResidentBytes), 1<<20))
			return nil

		case len(key) == 18 && bytes.Equal(key[:2], sessionFencePrefix[:]):
			if !statePresent || uint64(len(historicalFences)) >= state.HistoricalFenceCount {
				return ErrSessionCorrupt
			}
			f, err := openSessionFence(value)
			if err != nil || !validHistoricalSessionFence(state, f) {
				return ErrSessionCorrupt
			}
			want := sessionFenceKey(f.routing, f.generation)
			if !bytes.Equal(key, want[:]) {
				return ErrSessionCorrupt
			}
			historicalFences[want] = f
			return nil

		case isExecutionSessionLapseKey(key):
			if !statePresent || uint64(len(lapses)) >= state.ExecutionSessionLapseCount {
				return fmt.Errorf("%w: execution-session lapse row", ErrSessionCorrupt)
			}
			deadline, digest, epoch, err := openExecutionSessionLapseRow(key, value)
			if err != nil {
				return err
			}
			if lapses == nil {
				lapses = make([]scannedLapse, 0, int(min(state.ExecutionSessionLapseCount, uint64(1024))))
			}
			lapses = append(lapses, scannedLapse{deadline: deadline, digest: digest, epoch: epoch})
			return nil

		case len(key) == 1+sha256.Size && key[0] == 1:
			if !statePresent {
				return fmt.Errorf("%w: session before state", ErrSessionCorrupt)
			}
			view, err := OpenSessionRecord(value)
			if err != nil {
				return err
			}
			want := SessionStorageKey(view.Digest)
			if !bytes.Equal(key, want[:]) || view.RetryWindow != retryWindow ||
				view.ClientEpoch > state.SessionEpochHighWater ||
				view.HighSequence == 0 || view.AckThrough >= view.HighSequence ||
				view.PhysicalSlotCount == 0 {
				return fmt.Errorf("%w: session header", ErrSessionCorrupt)
			}
			if _, duplicate := sessions[view.Digest]; duplicate {
				return fmt.Errorf("%w: duplicate session", ErrSessionCorrupt)
			}
			if sessionCount >= maxSessions {
				return fmt.Errorf("%w: session count exceeds configured bound", ErrSessionCorrupt)
			}
			stableDigest := sessionAuthorityIdentityKey(view.AuthorityClass, view.Tenant, view.ClientID)
			if _, duplicate := activeIdentities[stableDigest]; duplicate ||
				len(tenantArena) > math.MaxInt32-len(view.Tenant) {
				return fmt.Errorf("%w: duplicate or excessive stable identity", ErrSessionCorrupt)
			}
			offset := len(tenantArena)
			tenantArena = append(tenantArena, view.Tenant...)
			sessions[view.Digest] = scannedSession{
				epoch: view.ClientEpoch, authorityClass: view.AuthorityClass,
				tenantOffset: uint32(offset), tenantBytes: uint8(len(view.Tenant)),
				clientID:     view.ClientID,
				highSequence: view.HighSequence, leaseDeadline: view.LeaseDeadlineUnixNano,
				physicalSlots: view.PhysicalSlotCount,
				retryWindow:   view.RetryWindow, status: view.Status,
			}
			activeIdentities[stableDigest] = view.Digest
			sessionEpochs = append(sessionEpochs, view.ClientEpoch)
			sessionCount++
			if executionSessionLapses(view.AuthorityClass, view.LeaseDeadlineUnixNano) {
				lapsingSessions++
			}
			return nil

		case len(key) == 1+sha256.Size+2 && key[0] == 2:
			if !statePresent {
				return fmt.Errorf("%w: slot before state", ErrSessionCorrupt)
			}
			view, err := OpenSessionSlot(value)
			if err != nil {
				return err
			}
			want, err := SessionSlotStorageKey(view.SessionDigest, view.Slot)
			if err != nil || !bytes.Equal(key, want[:]) {
				return fmt.Errorf("%w: slot key mismatch", ErrSessionCorrupt)
			}
			summary, ok := sessions[view.SessionDigest]
			if !ok || view.Slot >= summary.physicalSlots {
				return fmt.Errorf("%w: slot outside session header", ErrSessionCorrupt)
			}
			// RangeRaw emits each live KV key once in bytewise order. The exact
			// key/value round trip above therefore makes every increment a
			// distinct slot ordinal. Since each ordinal is also below
			// physicalSlots, the exact count checked after the scan proves the
			// complete [0, physicalSlots) set without a per-session bitmap.
			summary.seenSlots++
			if err := validateStoredSessionSlot(state, view, sessionFenceLookup{fences: historicalFences}); err != nil {
				return err
			}
			if view.ResultCode == ResultStaleFence {
				unfencedSlots++
			} else if view.RoutingVersion != state.Binding.RoutingVersion || view.RouteGeneration != state.Binding.RouteGeneration {
				historicalSeen[sessionFenceKey(view.RoutingVersion, view.RouteGeneration)]++
			}
			if err := validateSessionSlotAgainstHeader(SessionView{
				Digest: view.SessionDigest, ClientEpoch: summary.epoch,
				AuthorityClass: summary.authorityClass,
				HighSequence:   summary.highSequence, RetryWindow: summary.retryWindow,
				LeaseDeadlineUnixNano: summary.leaseDeadline,
				PhysicalSlotCount:     summary.physicalSlots, Status: summary.status,
			}, view); err != nil {
				return err
			}
			order := sessionAppliedOrder{
				orderedLast:  summary.orderedLastApplied,
				wrappedFirst: summary.wrappedFirstApplied,
				wrappedLast:  summary.wrappedLastApplied,
			}
			if err := order.observe(summary.highSequence, summary.retryWindow, view); err != nil {
				return err
			}
			summary.orderedLastApplied = order.orderedLast
			summary.wrappedFirstApplied = order.wrappedFirst
			summary.wrappedLastApplied = order.wrappedLast
			summary.currentSlots++
			if view.ClientSequence == summary.highSequence {
				summary.latestSeen = true
				summary.latestResult = view.ResultCode
			}
			sessions[view.SessionDigest] = summary
			slotCount++
			return nil

		case len(key) == 1+sha256.Size && key[0] == 3:
			if !statePresent {
				return fmt.Errorf("%w: authority binding before state", ErrSessionCorrupt)
			}
			view, err := OpenAuthorityBinding(value)
			want := AuthorityBindingStorageKey(view.Digest)
			if err != nil || !bytes.Equal(key, want[:]) {
				return errors.Join(err, fmt.Errorf("%w: authority binding key", ErrSessionCorrupt))
			}
			if _, duplicate := authorities[view.Digest]; duplicate || authorityCount >= maxSessions {
				return fmt.Errorf("%w: duplicate or excessive authority binding", ErrSessionCorrupt)
			}
			// A binding lives exactly as long as its session.
			if _, active := activeIdentities[view.Digest]; !active {
				return fmt.Errorf("%w: authority binding without session", ErrSessionCorrupt)
			}
			if sessionDigest, active := activeIdentities[view.Digest]; active {
				summary := sessions[sessionDigest]
				start, end := int(summary.tenantOffset), int(summary.tenantOffset)+int(summary.tenantBytes)
				if end > len(tenantArena) || summary.clientID != view.ClientID ||
					!bytes.Equal(tenantArena[start:end], view.Tenant) {
					return fmt.Errorf("%w: authority identity collision", ErrSessionCorrupt)
				}
			}
			authorities[view.Digest] = view.AuthorityClass
			knownSessionDigests[SessionKey(view.AuthorityClass, view.Tenant, view.ClientID)] = struct{}{}
			authorityCount++
			return nil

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
			if importingLedger && (len(transactionResult) == 0 || transactionResult[0] == nil || !transactionResult[0].resumeLedgerBootstrap || !requestLedgerRange.enabled() || state.Applied != 1 || state.LastKind != RecordStaticSnapshot || stateHasRequestLedger(state)) {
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
			if _, known := knownSessionDigests[record.SessionDigest]; !known {
				return fmt.Errorf("%w: unbound route-gate result", ErrStateCorrupt)
			}
			routeGateResultCount++
			return nil

		case len(key) == transactionControlStorageKeyBytes && key[0] == transactionControlPrefix:
			if !statePresent {
				return fmt.Errorf("%w: transaction control before state", ErrTransactionStateCorrupt)
			}
			if transactionScopeScratch == nil {
				transactionScopeScratch = make([]distributedtxn.IntentScope, distributedtxn.MaxIntentScopes)
			}
			view, openErr := OpenTransactionControlInto(value, transactionScopeScratch)
			want, keyErr := view.StorageKey()
			if openErr != nil || keyErr != nil || !bytes.Equal(key, want[:]) ||
				view.LastAppliedIndex > state.Applied {
				return errors.Join(openErr, keyErr, ErrTransactionStateCorrupt)
			}
			if transactionControlCount >= state.TransactionControlCount {
				return fmt.Errorf("%w: excessive transaction control", ErrTransactionStateCorrupt)
			}
			control := view.TransactionControl
			control.IntentScopes = nil
			active := transactionControlActive(control)
			transactionControlCount++
			if active {
				identity := scannedTransactionKey{role: view.Role, id: view.ID}
				if _, duplicate := transactionControls[identity]; duplicate {
					return fmt.Errorf("%w: duplicate active transaction control", ErrTransactionStateCorrupt)
				}
				transactionControls[identity] = &scannedTransactionControl{
					control:         control,
					residentControl: uint64(len(key) + len(value)),
				}
				activeTransactionCount++
			} else if uint64(len(key)+len(value)) != control.ResidentControlBytes {
				return fmt.Errorf("%w: terminal transaction control bytes", ErrTransactionStateCorrupt)
			} else {
				retiredTransactionControlsList = append(retiredTransactionControlsList, retiredTransactionEntry{
					lastApplied:   control.LastAppliedIndex,
					key:           want,
					residentBytes: control.ResidentControlBytes,
				})
			}
			return addTransactionResidentBytes(&transactionResidentBytes, len(key), len(value))

		case len(key) == transactionPayloadStorageKeyBytes && key[0] == transactionPayloadPrefix:
			if !statePresent {
				return ErrTransactionStateCorrupt
			}
			view, openErr := OpenTransactionCoordinatorPayload(value)
			want, keyErr := view.StorageKey()
			summary := transactionControls[scannedTransactionKey{
				role: distributedtxn.ReplicatedRoleCoordinator, id: view.ID,
			}]
			if openErr != nil || keyErr != nil || !bytes.Equal(key, want[:]) || summary == nil ||
				summary.payloadSeen || view.Kind != summary.control.PayloadKind {
				return errors.Join(openErr, keyErr, ErrTransactionStateCorrupt)
			}
			summary.payloadSeen = true
			summary.payloadRows++
			summary.residentPayload += uint64(len(key) + len(value))
			if view.Kind == distributedtxn.ReplicatedPayloadInteractiveCoordinator {
				if !transactionInteractiveCoordinatorPayloadValid(summary.control, view.Payload) {
					return ErrTransactionStateCorrupt
				}
			} else if view.Kind == distributedtxn.ReplicatedPayloadCoordinator {
				var targetScratch [distributedtxn.MaxInlineTargets]distributedtxn.TransactionTargetRef
				record, recordErr := distributedtxn.OpenCoordinatorInto(view.Payload, targetScratch[:])
				if recordErr != nil || view.Digest != summary.control.PayloadDigest ||
					uint64(len(view.Payload)) != summary.control.PayloadBytes ||
					uint64(len(record.Targets)) != summary.control.PayloadCount {
					return errors.Join(recordErr, ErrTransactionStateCorrupt)
				}
			} else {
				record, recordErr := distributedtxn.OpenManifestCoordinator(view.Payload)
				if recordErr != nil || len(view.Payload) != distributedtxn.ReplicatedManifestCoordinatorRecordBytes ||
					record.Manifest.EncodedBytes != summary.control.PayloadBytes ||
					record.Manifest.TargetCount != summary.control.PayloadCount {
					return errors.Join(recordErr, ErrTransactionStateCorrupt)
				}
				summary.manifestDescriptor = record.Manifest
				summary.manifestDescriptorSeen = true
				summary.manifestCreation = &scannedManifestCreation{}
				copy(summary.manifestCreation.coordinator[:], view.Payload)
			}
			transactionPayloadRows++
			if residentErr := addTransactionResidentBytes(&transactionResidentBytes, len(key), len(value)); residentErr != nil {
				return residentErr
			}
			return nil

		case len(key) == transactionManifestKeyBytes && key[0] == transactionManifestPrefix:
			if !statePresent {
				return ErrTransactionStateCorrupt
			}
			if manifestTargetScratch == nil {
				manifestTargetScratch = make([]distributedtxn.TransactionTargetRef,
					distributedtxn.MaxManifestPageTargets)
				manifestIdentityScratch = make([]byte,
					distributedtxn.MaxManifestPageTargets*distributedtxn.MaxShardIdentityBytes*2)
			}
			view, openErr := OpenTransactionManifestPageInto(
				value, manifestTargetScratch, manifestIdentityScratch,
			)
			want, keyErr := view.StorageKey()
			summary := transactionControls[scannedTransactionKey{
				role: distributedtxn.ReplicatedRoleCoordinator, id: view.ID,
			}]
			if openErr != nil || keyErr != nil || !bytes.Equal(key, want[:]) || summary == nil ||
				summary.control.PayloadKind != distributedtxn.ReplicatedPayloadManifestCoordinator ||
				summary.manifestCreation == nil ||
				view.Index != summary.manifestNextPage ||
				view.FirstTarget != summary.manifestNextTarget {
				return errors.Join(openErr, keyErr, ErrTransactionStateCorrupt)
			}
			// A manifest begin starts with exactly min(total pages,
			// MaxManifestSegmentsPerCommand). Later appends must not change the
			// immutable creation/retry digest. Pages are ordered by transaction
			// and ordinal, allowing one streaming hash for the scan.
			initialPages := min(summary.manifestDescriptor.SegmentCount,
				distributedtxn.MaxManifestSegmentsPerCommand)
			if view.Index < initialPages {
				if view.Index == 0 {
					manifestCreationControl = summary
					if manifestCreationHash == nil {
						manifestCreationHash = sha256.New()
					} else {
						manifestCreationHash.Reset()
					}
					_, _ = manifestCreationHash.Write(summary.manifestCreation.coordinator[:])
				}
				if manifestCreationControl != summary {
					return ErrTransactionStateCorrupt
				}
				_, _ = manifestCreationHash.Write(view.Raw)
				if view.Index == 0 || view.Index+1 == initialPages {
					var digest distributedtxn.Digest
					_ = manifestCreationHash.Sum(digest[:0])
					if view.Index == 0 && digest != summary.control.MutationDigest {
						return fmt.Errorf("%w: manifest creation seed", ErrTransactionStateCorrupt)
					}
					if view.Index+1 == initialPages {
						if digest != summary.control.PayloadDigest {
							return fmt.Errorf("%w: manifest creation payload", ErrTransactionStateCorrupt)
						}
						summary.manifestCreation.authenticated = true
					}
				}
			}
			summary.manifestNextPage++
			summary.manifestNextTarget += uint64(view.TargetCount)
			if summary.manifestEncodedBytes > math.MaxUint64-uint64(len(view.Raw)) {
				return ErrTransactionStateCorrupt
			}
			summary.manifestEncodedBytes += uint64(len(view.Raw))
			summary.manifestChain = advanceTransactionManifestChain(
				summary.manifestChain, view.Index, view.Digest,
			)
			summary.payloadRows++
			summary.residentManifest += uint64(len(key) + len(value))
			transactionPayloadRows++
			return addTransactionResidentBytes(&transactionResidentBytes, len(key), len(value))

		case len(key) == transactionRelationPayloadKeyBytes && key[0] == transactionMutationPrefix:
			if !statePresent {
				return ErrTransactionStateCorrupt
			}
			view, openErr := OpenTransactionRelationPayload(value)
			want, keyErr := view.StorageKey()
			summary := transactionControls[scannedTransactionKey{
				role: distributedtxn.ReplicatedRoleTarget, id: view.ID,
			}]
			if openErr != nil || keyErr != nil || !bytes.Equal(key, want[:]) || summary == nil {
				return errors.Join(openErr, keyErr, ErrTransactionStateCorrupt)
			}
			if mutationScanControl == nil || mutationScanID != view.ID {
				if finishErr := finishMutationScan(); finishErr != nil {
					return finishErr
				}
				mutationScanID = view.ID
				mutationScanControl = summary
				if mutationScanHash == nil {
					mutationScanHash = sha256.New()
				} else {
					mutationScanHash.Reset()
				}
				mutationScanRelations = 0
				mutationScanMutations = 0
				mutationScanLastRelation = 0
			}
			if summary != mutationScanControl || view.Relation <= mutationScanLastRelation ||
				mutationScanRelations == math.MaxUint16 ||
				mutationScanMutations > math.MaxUint32-uint64(view.Count) {
				return ErrTransactionStateCorrupt
			}
			if summary.control.PayloadRelationCount > 1 {
				var header [8]byte
				binary.LittleEndian.PutUint16(header[0:2], uint16(view.Relation))
				binary.LittleEndian.PutUint16(header[2:4], uint16(view.Count))
				binary.LittleEndian.PutUint32(header[4:8], uint32(len(view.MutationBytes())))
				_, _ = mutationScanHash.Write(header[:])
			}
			_, _ = mutationScanHash.Write(view.MutationBytes())
			mutationScanRelations++
			mutationScanMutations += uint64(view.Count)
			mutationScanLastRelation = view.Relation
			if summary.mutationKeys == nil {
				summary.mutationKeys = make(map[transactionIntentIdentity]scannedMutationKey)
			}
			mutations := view.Batch.Mutations()
			for mutations.Next() {
				mutation := mutations.Mutation()
				mutationIdentity := transactionIntentIdentity{
					relation: view.Relation, digest: sha256.Sum256(mutation.Key),
				}
				if prior, exists := summary.mutationKeys[mutationIdentity]; exists {
					start, end := uint64(prior.keyOffset), uint64(prior.keyOffset)+uint64(prior.keyBytes)
					if end > uint64(len(transactionIntentKeys)) ||
						!bytes.Equal(transactionIntentKeys[start:end], mutation.Key) {
						return fmt.Errorf("%w: mutation key hash collision", ErrTransactionStateCorrupt)
					}
					continue
				}
				if uint64(len(transactionIntentKeys))+uint64(len(mutation.Key)) > math.MaxUint32 {
					return fmt.Errorf("%w: transaction intent key arena", ErrTransactionStateCorrupt)
				}
				offset := len(transactionIntentKeys)
				transactionIntentKeys = append(transactionIntentKeys, mutation.Key...)
				summary.mutationKeys[mutationIdentity] = scannedMutationKey{
					keyOffset: uint32(offset), keyBytes: uint32(len(mutation.Key)),
				}
			}
			summary.mutationRows += uint64(view.Count)
			summary.payloadRows++
			summary.residentMutation += uint64(len(key) + len(value))
			transactionPayloadRows++
			return addTransactionResidentBytes(&transactionResidentBytes, len(key), len(value))

		case len(key) == transactionPagedRelationPayloadKeyBytes && key[0] == transactionMutationPrefix:
			if !statePresent {
				return ErrTransactionStateCorrupt
			}
			view, openErr := OpenTransactionRelationPayload(value)
			want, n, keyErr := view.RowKey()
			summary := transactionControls[scannedTransactionKey{
				role: distributedtxn.ReplicatedRoleTarget, id: view.ID,
			}]
			if openErr != nil || keyErr != nil || !view.Paged || !bytes.Equal(key, want[:n]) ||
				summary == nil || !summary.control.Paged ||
				view.Page < summary.control.PagesReleased || view.Page >= summary.control.PagesStaged {
				return errors.Join(openErr, keyErr, ErrTransactionStateCorrupt)
			}
			scan := &summary.paged
			if pagedScan != summary {
				if finishErr := finishPagedScan(); finishErr != nil {
					return finishErr
				}
				pagedScan = summary
				if pagedPlain == nil {
					pagedPlain, pagedFramed = sha256.New(), sha256.New()
				}
				pagedChain = distributedtxn.TargetPageChainSeed(view.ID)
			} else if view.Page != scan.lastPage {
				finishPagedPage()
			}
			if pagedRelations == math.MaxUint16 || pagedMutations > math.MaxUint32-uint64(view.Count) {
				return ErrTransactionStateCorrupt
			}
			var header [8]byte
			binary.LittleEndian.PutUint16(header[0:2], uint16(view.Relation))
			binary.LittleEndian.PutUint16(header[2:4], uint16(view.Count))
			binary.LittleEndian.PutUint32(header[4:8], uint32(len(view.MutationBytes())))
			_, _ = pagedFramed.Write(header[:])
			_, _ = pagedFramed.Write(view.MutationBytes())
			_, _ = pagedPlain.Write(view.MutationBytes())
			pagedRelations++
			pagedMutations += uint64(view.Count)
			pagedLastRelation = view.Relation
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
			distinct := make(map[[sha256.Size]byte]struct{}, view.Count)
			mutations := view.Batch.Mutations()
			for mutations.Next() {
				digest := sha256.Sum256(mutations.Mutation().Key)
				if _, repeat := distinct[digest]; repeat {
					continue
				}
				distinct[digest] = struct{}{}
				scan.keys.add(view.Relation, digest)
			}
			summary.mutationRows += uint64(view.Count)
			summary.payloadRows++
			summary.residentMutation += uint64(len(key) + len(value))
			transactionPayloadRows++
			return addTransactionResidentBytes(&transactionResidentBytes, len(key), len(value))

		case isTransactionIntentStorageKey(key):
			if !statePresent {
				return ErrTransactionStateCorrupt
			}
			view, openErr := OpenTransactionIntent(value)
			want, keyErr := view.StorageKey()
			summary := transactionControls[scannedTransactionKey{
				role: distributedtxn.ReplicatedRoleTarget, id: view.ID,
			}]
			if openErr == nil && keyErr == nil && bytes.Equal(key, want[:]) &&
				summary != nil && summary.control.Paged {
				summary.paged.intents.add(view.Relation, view.KeyHash)
				summary.intentRows++
				summary.residentIntent += uint64(len(key) + len(value))
				transactionIntentRows++
				pagedTransactionIntentRows++
				return addTransactionResidentBytes(&transactionResidentBytes, len(key), len(value))
			}
			identity := transactionIntentIdentity{relation: view.Relation, digest: view.KeyHash}
			mutationKey, mutationFound := scannedMutationKey{}, false
			if summary != nil {
				mutationKey, mutationFound = summary.mutationKeys[identity]
			}
			mutationKeyStart := uint64(mutationKey.keyOffset)
			mutationKeyEnd := mutationKeyStart + uint64(mutationKey.keyBytes)
			if openErr != nil || keyErr != nil || !bytes.Equal(key, want[:]) || summary == nil ||
				!mutationFound || mutationKey.intentSeen ||
				mutationKeyEnd > uint64(len(transactionIntentKeys)) ||
				!bytes.Equal(transactionIntentKeys[mutationKeyStart:mutationKeyEnd], view.RawKey) {
				return errors.Join(openErr, keyErr, ErrTransactionStateCorrupt)
			}
			if _, collision := activeTransactionIntents[identity]; collision {
				return fmt.Errorf("%w: duplicate intent ownership", ErrTransactionStateCorrupt)
			}
			activeTransactionIntents[identity] = reopenedTransactionIntentOwner{
				id: view.ID, keyOffset: mutationKey.keyOffset, keyBytes: mutationKey.keyBytes,
			}
			mutationKey.intentSeen = true
			summary.mutationKeys[identity] = mutationKey
			summary.intentRows++
			summary.residentIntent += uint64(len(key) + len(value))
			transactionIntentRows++
			return addTransactionResidentBytes(&transactionResidentBytes, len(key), len(value))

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
			record, openErr := executionpin.OpenRecord(value)
			want := executionPinRecordStorageKey(record.PinID)
			// A pin record lives only while its pin is held: the terminal
			// entry that releases it deletes it.
			if openErr != nil || !bytes.Equal(key, want[:]) || record.Status != executionpin.StatusActive ||
				record.LastApplied > state.Applied || record.AcquireApplied > state.Applied ||
				record.LeaseApplied > state.Applied || record.TerminalApplied > state.Applied ||
				executionPinRecordCount >= state.ExecutionPinRecordCount {
				return errors.Join(openErr, ErrExecutionPinStateCorrupt)
			}
			executionPinRecordCount++
			executionPinResidentBytes += uint64(len(key) + len(value))
			if record.Status == executionpin.StatusActive {
				if _, duplicate := activeExecutionPins[record.PinID]; duplicate {
					return ErrExecutionPinStateCorrupt
				}
				activeExecutionPins[record.PinID] = &scannedExecutionPin{
					record: record, digest: sha256.Sum256(value),
				}
			}
			return nil

		case len(key) == executionPinActiveStorageKeyBytes && key[0] == executionPinActivePrefix:
			if !statePresent || len(value) != executionPinActiveValueBytes {
				return ErrExecutionPinStateCorrupt
			}
			var pin executionpin.PinID
			copy(pin[:], key[executionPinActiveStorageKeyBytes-len(pin):])
			summary := activeExecutionPins[pin]
			if summary == nil || summary.activeSeen {
				return ErrExecutionPinStateCorrupt
			}
			want := executionPinActiveStorageKey(summary.record)
			if !bytes.Equal(key, want[:]) || !bytes.Equal(value, summary.digest[:]) {
				return ErrExecutionPinStateCorrupt
			}
			summary.activeSeen = true
			activeExecutionPinCount++
			executionPinResidentBytes += uint64(len(key) + len(value))
			return nil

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
		return State{}, false, 0, 0, 0, nil, err
	}
	if err := finishPagedScan(); err != nil {
		return State{}, false, 0, 0, 0, nil, err
	}
	if err := finishMutationScan(); err != nil {
		return State{}, false, 0, 0, 0, nil, err
	}
	if err := ledgerScan.finish(state); err != nil {
		return State{}, false, 0, 0, 0, nil, err
	}
	if state.LastKind == RecordStaticSnapshot && state.RequestLedgerReservedBytes != 0 {
		d := routeGateStatus.Drain
		if ledgerScan.actualOpenRequests != 0 || !routeGateHeadPresent || d.State != routegate.DrainReleased ||
			string(d.Identity[:8]) != ledgerRootDomain || d.Binding != routegate.Binding(SplitCaptureBindingDigest(state.Binding)) {
			return State{}, false, 0, 0, 0, nil, fmt.Errorf("%w: unauthenticated ledger reservation", ErrStateCorrupt)
		}
	}
	if !statePresent {
		if sessionCount != 0 || slotCount != 0 || authorityCount != 0 || routeGateHeadPresent ||
			len(routeGateRecords) != 0 || routeGateResultCount != 0 {
			return State{}, false, 0, 0, 0, nil, fmt.Errorf("%w: rows without state", ErrStateCorrupt)
		}
		gate, gateOK := routegate.NewMachine(1, routeGateMaxRecords)
		if !gateOK {
			return State{}, false, 0, 0, 0, nil, ErrInvalidOptions
		}
		return State{}, false, 0, 0, 0, gate, nil
	}
	if sessionCount != state.SessionCount || slotCount != state.SessionSlotCount ||
		authorityCount != state.AuthorityBindingCount {
		return State{}, false, 0, 0, 0, nil, fmt.Errorf("%w: session row counts", ErrStateCorrupt)
	}
	// Every execution session that holds no pin has exactly one lapse row,
	// naming its own deadline and epoch; no other row exists.
	if uint64(len(lapses)) != state.ExecutionSessionLapseCount || lapsingSessions != state.ExecutionSessionLapseCount {
		return State{}, false, 0, 0, 0, nil, fmt.Errorf("%w: execution-session lapse rows", ErrSessionCorrupt)
	}
	for _, lapse := range lapses {
		summary, ok := sessions[lapse.digest]
		if !ok || summary.epoch != lapse.epoch || summary.leaseDeadline != lapse.deadline ||
			!executionSessionLapses(summary.authorityClass, summary.leaseDeadline) {
			return State{}, false, 0, 0, 0, nil, fmt.Errorf("%w: execution-session lapse row", ErrSessionCorrupt)
		}
	}
	if err := checkExecutionPinHolders(sessions, activeExecutionPins); err != nil {
		return State{}, false, 0, 0, 0, nil, err
	}
	var historicalSlots uint64
	for key, f := range historicalFences {
		if historicalSeen[key] != f.refs || historicalSlots > math.MaxUint64-f.refs {
			return State{}, false, 0, 0, 0, nil, ErrSessionCorrupt
		}
		historicalSlots += f.refs
	}
	if uint64(len(historicalFences)) != state.HistoricalFenceCount || historicalSlots != state.HistoricalFenceSlots || unfencedSlots != state.UnfencedSessionSlots {
		return State{}, false, 0, 0, 0, nil, fmt.Errorf("%w: fence reference counts", ErrSessionCorrupt)
	}
	if routeGateResultCount > authorityCount*uint64(retryWindow) {
		return State{}, false, 0, 0, 0, nil, fmt.Errorf("%w: route-gate result bound", ErrStateCorrupt)
	}
	var openedRouteGate *routegate.Machine
	if routeGateHeadPresent {
		var restoreErr error
		openedRouteGate, restoreErr = routegate.RestoreMachine(
			routeGateStatus, routeGateMaxRecords, routeGateRecords,
		)
		if restoreErr != nil {
			return State{}, false, 0, 0, 0, nil, errors.Join(restoreErr, ErrStateCorrupt)
		}
	} else {
		var ok bool
		openedRouteGate, ok = routegate.NewMachine(1, routeGateMaxRecords)
		if !ok || len(routeGateRecords) != 0 || routeGateResultCount != 0 {
			return State{}, false, 0, 0, 0, nil, ErrStateCorrupt
		}
	}
	// Session tokens are Raft apply indices and therefore shard-wide unique. A
	// compact sorted vector costs eight bytes per active session—materially less
	// reopen RSS than a second Go map—while keeping corruption detection bounded
	// by active sessions rather than historical operations.
	slices.Sort(sessionEpochs)
	for i := 1; i < len(sessionEpochs); i++ {
		if sessionEpochs[i-1] == sessionEpochs[i] {
			return State{}, false, 0, 0, 0, nil, fmt.Errorf("%w: duplicate session epoch", ErrSessionCorrupt)
		}
	}
	for authorityDigest, sessionDigest := range activeIdentities {
		summary := sessions[sessionDigest]
		if class, ok := authorities[authorityDigest]; !ok || class != summary.authorityClass {
			return State{}, false, 0, 0, 0, nil,
				fmt.Errorf("%w: session authority binding digest=%x class=%d",
					ErrSessionCorrupt, authorityDigest, summary.authorityClass)
		}
	}
	for _, summary := range sessions {
		requiredCurrent := uint64(summary.retryWindow)
		if summary.highSequence < requiredCurrent {
			requiredCurrent = summary.highSequence
		}
		orderErr := (sessionAppliedOrder{
			orderedLast:  summary.orderedLastApplied,
			wrappedFirst: summary.wrappedFirstApplied,
			wrappedLast:  summary.wrappedLastApplied,
		}).finish(summary.highSequence, summary.retryWindow)
		if summary.seenSlots != summary.physicalSlots ||
			uint64(summary.currentSlots) != requiredCurrent || !summary.latestSeen ||
			orderErr != nil ||
			summary.status == SessionRetired && !isSessionTerminalResult(summary.latestResult) ||
			summary.status == SessionActive && isSessionTerminalResult(summary.latestResult) ||
			summary.latestResult == ResultSessionRevoked && summary.leaseDeadline != 0 ||
			summary.latestResult == ResultSessionRetired && summary.leaseDeadline == 0 {
			return State{}, false, 0, 0, 0, nil, fmt.Errorf("%w: incomplete session ring", ErrSessionCorrupt)
		}
	}
	if transactionControlCount != state.TransactionControlCount ||
		activeTransactionCount != state.ActiveTransactionCount ||
		transactionPayloadRows != state.TransactionPayloadRows ||
		transactionIntentRows != state.TransactionIntentRows ||
		transactionResidentBytes != state.TransactionResidentBytes ||
		uint64(len(activeTransactionIntents))+pagedTransactionIntentRows != state.TransactionIntentRows {
		return State{}, false, 0, 0, 0, nil,
			fmt.Errorf("%w: transaction image accounting", ErrTransactionStateCorrupt)
	}
	if executionPinRecordCount != state.ExecutionPinRecordCount ||
		activeExecutionPinCount != state.ActiveExecutionPinCount ||
		executionPinResidentBytes != state.ExecutionPinResidentBytes ||
		uint64(len(activeExecutionPins)) != state.ActiveExecutionPinCount {
		return State{}, false, 0, 0, 0, nil,
			fmt.Errorf("%w: execution-pin image accounting", ErrExecutionPinStateCorrupt)
	}
	for _, summary := range activeExecutionPins {
		if !summary.activeSeen {
			return State{}, false, 0, 0, 0, nil,
				fmt.Errorf("%w: missing active-scope row", ErrExecutionPinStateCorrupt)
		}
	}
	for _, summary := range transactionControls {
		control := summary.control
		if summary.residentControl != control.ResidentControlBytes ||
			summary.residentPayload != control.ResidentPayloadBytes ||
			summary.residentManifest != control.ResidentManifestBytes ||
			summary.residentMutation != control.ResidentMutationBytes ||
			summary.residentIntent != control.ResidentIntentBytes {
			return State{}, false, 0, 0, 0, nil,
				fmt.Errorf("%w: transaction resident counters", ErrTransactionStateCorrupt)
		}
		if control.Role == distributedtxn.ReplicatedRoleCoordinator {
			if !summary.payloadSeen || summary.residentPayload == 0 || summary.payloadRows == 0 {
				return State{}, false, 0, 0, 0, nil,
					fmt.Errorf("%w: coordinator creation payload", ErrTransactionStateCorrupt)
			}
			if control.PayloadKind == distributedtxn.ReplicatedPayloadManifestCoordinator {
				if !summary.manifestDescriptorSeen || summary.manifestCreation == nil ||
					!summary.manifestCreation.authenticated || summary.manifestNextPage == 0 ||
					summary.manifestNextTarget == 0 || summary.manifestEncodedBytes == 0 ||
					summary.manifestNextPage != control.ManifestNextPage ||
					summary.manifestNextTarget != control.ManifestNextTarget ||
					summary.manifestEncodedBytes != control.ManifestEncodedBytes ||
					summary.manifestChain != control.ManifestChainDigest {
					return State{}, false, 0, 0, 0, nil,
						fmt.Errorf("%w: manifest progress witness", ErrTransactionStateCorrupt)
				}
				descriptor := summary.manifestDescriptor
				complete := summary.manifestNextPage == descriptor.SegmentCount &&
					summary.manifestNextTarget == descriptor.TargetCount &&
					summary.manifestEncodedBytes == descriptor.EncodedBytes
				if complete && finishTransactionManifestRoot(
					summary.manifestChain, descriptor.TargetCount,
					descriptor.EncodedBytes, descriptor.SegmentCount,
				) != descriptor.Root {
					return State{}, false, 0, 0, 0, nil,
						fmt.Errorf("%w: manifest root", ErrTransactionStateCorrupt)
				}
				if distributedtxn.CoordinatorState(control.State) == distributedtxn.CoordinatorCommitted &&
					!complete {
					return State{}, false, 0, 0, 0, nil,
						fmt.Errorf("%w: committed incomplete manifest", ErrTransactionStateCorrupt)
				}
			}
			continue
		}
		if control.Paged {
			scan := summary.paged
			if scan.pages != control.PagesStaged-control.PagesReleased ||
				scan.keys != scan.intents || scan.intents.count != summary.intentRows ||
				summary.intentRows == 0 || summary.mutationRows > control.PayloadCount {
				return State{}, false, 0, 0, 0, nil,
					fmt.Errorf("%w: paged participant rows", ErrTransactionStateCorrupt)
			}
			continue
		}
		if summary.mutationRows != control.PayloadCount ||
			uint64(len(summary.mutationKeys)) != summary.intentRows ||
			summary.intentRows == 0 {
			return State{}, false, 0, 0, 0, nil,
				fmt.Errorf("%w: participant child row counts", ErrTransactionStateCorrupt)
		}
		for _, mutationKey := range summary.mutationKeys {
			if !mutationKey.intentSeen {
				return State{}, false, 0, 0, 0, nil,
					fmt.Errorf("%w: participant mutation lacks intent", ErrTransactionStateCorrupt)
			}
		}
	}
	if len(transactionResult) != 0 && transactionResult[0] != nil {
		transactionResult[0].intents = activeTransactionIntents
		transactionResult[0].intentKeys = transactionIntentKeys
		transactionResult[0].activation = splitActivation
		prepared := make([]hlc.Timestamp, 0, max(len(transactionControls), 16))
		for _, summary := range transactionControls {
			if targetHoldsClosure(summary.control) {
				prepared = append(prepared, summary.control.PrepareTimestamp)
			}
		}
		transactionResult[0].prepared = prepared
		transactionResult[0].retired = retiredTransactionControlsList
	}
	return state, true, sessionCount, slotCount, authorityCount, openedRouteGate, nil
}

func transactionControlActive(control TransactionControl) bool {
	if control.Role == distributedtxn.ReplicatedRoleCoordinator {
		return distributedtxn.CoordinatorState(control.State) != distributedtxn.CoordinatorRetired
	}
	return distributedtxn.TargetState(control.State) != distributedtxn.TargetReleased
}

func addTransactionResidentBytes(total *uint64, keyBytes, valueBytes int) error {
	if total == nil || keyBytes < 0 || valueBytes < 0 ||
		uint64(keyBytes) > math.MaxUint64-uint64(valueBytes) ||
		*total > math.MaxUint64-uint64(keyBytes)-uint64(valueBytes) {
		return fmt.Errorf("%w: transaction resident byte overflow", ErrTransactionStateCorrupt)
	}
	*total += uint64(keyBytes + valueBytes)
	return nil
}

var scannedTransactionMutationDigestDomain = [...]byte{
	'V', 'i', 'b', 'e', 'D', 'B', '/', 't', 'x', 'n', '/', 'r', 'e', 'l', '/', '1', 0,
}

func validateStoredSessionSlot(state State, slot SessionSlotView, lookup ...sessionFenceLookup) error {
	if !isSessionResultCode(slot.ResultCode) {
		return fmt.Errorf("%w: unsupported completion result grammar", ErrSessionCorrupt)
	}
	if slot.AppliedSequence < 2 || slot.AppliedSequence > state.Applied ||
		state.ReplicaSetVersion > 1 && slot.AppliedSequence == state.ReplicaSetVersion {
		return fmt.Errorf("%w: retained session result binding", ErrSessionCorrupt)
	}
	if slot.ResultCode != ResultStaleFence {
		if slot.ReplicaSetVersion >= slot.AppliedSequence ||
			slot.ReplicaSetVersion > state.ReplicaSetVersion ||
			slot.ActivePolicyGeneration != state.Binding.ActivePolicyGeneration ||
			slot.ProtectionEpoch != state.Binding.ProtectionEpoch ||
			slot.RoutingVersion > state.Binding.RoutingVersion ||
			slot.RouteGeneration > state.Binding.RouteGeneration {
			return fmt.Errorf("%w: retained session result mutable binding", ErrSessionCorrupt)
		}
		if slot.RoutingVersion == state.Binding.RoutingVersion && slot.RouteGeneration == state.Binding.RouteGeneration {
			if slot.AppliedSequence <= state.FenceApplied {
				return ErrSessionCorrupt
			}
		} else {
			if len(lookup) != 1 {
				return ErrSessionCorrupt
			}
			f, err := lookup[0].get(state, slot.RoutingVersion, slot.RouteGeneration)
			if err != nil || slot.AppliedSequence <= f.start || slot.AppliedSequence >= f.end {
				return ErrSessionCorrupt
			}
		}
	}
	return nil
}

func validateSessionSlotAgainstHeader(session SessionView, slot SessionSlotView) error {
	if session.Digest != slot.SessionDigest || session.ClientEpoch != slot.ClientEpoch ||
		session.AuthorityClass != slot.AuthorityClass {
		return fmt.Errorf("%w: retained session result identity", ErrSessionCorrupt)
	}
	expected, ok := canonicalSessionSlotSequence(
		session.HighSequence, session.RetryWindow, slot.Slot,
	)
	if !ok || slot.Slot >= session.PhysicalSlotCount || slot.ClientSequence != expected {
		return fmt.Errorf("%w: retained session result sequence", ErrSessionCorrupt)
	}
	if isSessionTerminalResult(slot.ResultCode) {
		if session.Status != SessionRetired || slot.ClientSequence != session.HighSequence {
			return fmt.Errorf("%w: misplaced session retirement result", ErrSessionCorrupt)
		}
		if slot.ResultCode == ResultSessionRevoked && session.LeaseDeadlineUnixNano != 0 ||
			slot.ResultCode == ResultSessionRetired && session.LeaseDeadlineUnixNano == 0 {
			return fmt.Errorf("%w: terminal session lease mismatch", ErrSessionCorrupt)
		}
	} else if session.Status == SessionRetired && slot.ClientSequence == session.HighSequence {
		return fmt.Errorf("%w: retired session lacks terminal result", ErrSessionCorrupt)
	}
	return nil
}

func canonicalSessionSlotSequence(high uint64, window uint16, slot uint16) (uint64, bool) {
	if window == 0 || slot >= window {
		return 0, false
	}
	base := uint64(slot) + 1
	if base > high {
		return 0, false
	}
	width := uint64(window)
	return base + (high-base)/width*width, true
}

type sessionAppliedOrder struct {
	orderedLast  uint64
	wrappedFirst uint64
	wrappedLast  uint64
}

func (o *sessionAppliedOrder) observe(high uint64, window uint16, slot SessionSlotView) error {
	if o == nil || window == 0 {
		return fmt.Errorf("%w: nil session apply order", ErrSessionCorrupt)
	}
	wrapped := high > uint64(window) &&
		uint64(slot.Slot) < high%uint64(window)
	if wrapped {
		if o.wrappedLast != 0 && slot.AppliedSequence <= o.wrappedLast {
			return fmt.Errorf("%w: session result order", ErrSessionCorrupt)
		}
		if o.wrappedFirst == 0 {
			o.wrappedFirst = slot.AppliedSequence
		}
		o.wrappedLast = slot.AppliedSequence
		return nil
	}
	if o.orderedLast != 0 && slot.AppliedSequence <= o.orderedLast {
		return fmt.Errorf("%w: session result order", ErrSessionCorrupt)
	}
	o.orderedLast = slot.AppliedSequence
	return nil
}

func (o sessionAppliedOrder) finish(high uint64, window uint16) error {
	if window != 0 && high > uint64(window) && high%uint64(window) != 0 &&
		(o.orderedLast == 0 || o.wrappedFirst == 0 || o.orderedLast >= o.wrappedFirst) {
		return fmt.Errorf("%w: session result order", ErrSessionCorrupt)
	}
	return nil
}
