package replicatedstate

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/routegate"
	"github.com/thesyncim/vibedb/store/durable"
)

var (
	errStopSessionPrefix = errors.New("replicatedstate: stop session-prefix probe")
	errPastRangePrefix   = errors.New("replicatedstate: past range prefix")
)

type commandPlan struct {
	command               replication.CommandView
	authorityDigest       [32]byte
	authorityKey          [33]byte
	authorityRecord       []byte
	sessionDigest         [32]byte
	sessionKey            [33]byte
	slotKey               [35]byte
	sessionRecord         []byte
	slotRecord            []byte
	routeGateResultKey    [routeGateResultKeyBytes]byte
	routeGateResult       []byte
	routeGateCommand      routegate.Command
	routeGateApply        bool
	routeGateRows         []routeGateRowMutation
	routeGateOutcome      routegate.Outcome
	changes               []finalMutation
	systemRows            []transactionRowMutation
	executionPinDelta     executionPinStateDelta
	fenceDelta            sessionFenceDelta
	relations             []plannedRelationChanges
	dataChainDigest       [32]byte
	resultCode            uint32
	affectedRows          int64
	refusal               error
	refusalDetail         MutationRefusal
	hasRefusalDetail      bool
	writeSession          bool
	splitCaptureActivated bool
	splitCaptureRetired   bool
	writeAuthority        bool
	deleteAuthority       bool
	writeSlot             bool
	newSession            bool
	newAuthority          bool
	newPhysicalSlot       bool
	advanceEpoch          uint64
	deleteSession         bool
	deleteSlots           uint16
	release               bool
	exactDuplicate        bool
	conflict              bool
	// stagesRows marks an entry that State.ContentApplied counts.
	stagesRows bool
	// holdsExecutionPin marks an applied pin command whose lease names the
	// proposing execution session as holder.
	holdsExecutionPin bool
	// reclaimVictims are other sessions this entry deletes whole: the
	// previous holder of a pin, or lapsed sessions an Open reclaims.
	reclaimVictims     [maxLapsedReclaimsPerOpen]sessionReclaimVictim
	reclaimVictimCount int
	reclaimCounts      sessionReclaimCounts
	// lapseRows is the change this entry makes to the proposing session's
	// own execution-session lapse row: +1 written, -1 deleted.
	lapseRows int
}

type routeGateRowMutation struct {
	key    []byte
	value  []byte
	delete bool
}

func planRouteGateRows(
	current *routegate.Machine,
	command routegate.Command,
	outcome routegate.Outcome,
) ([]routeGateRowMutation, error) {
	if current == nil || !outcome.Mutated {
		return nil, ErrStateCorrupt
	}
	head, err := routegate.AppendHead(make([]byte, 0, routegate.HeadBytes), outcome.Status)
	if err != nil {
		return nil, err
	}
	rows := make([]routeGateRowMutation, 0, 2)
	rows = append(rows, routeGateRowMutation{key: routeGateHeadKey, value: head})
	switch command.Operation {
	case routegate.OperationBeginExclusive, routegate.OperationReleaseExclusive:
	case routegate.OperationCompactReleased:
		identity, found := current.CompactCandidate()
		if !found {
			break
		}
		key, keyErr := routeGatePinStorageKey(identity)
		if keyErr != nil {
			return nil, keyErr
		}
		rows = append(rows, routeGateRowMutation{
			key: append([]byte(nil), key[:]...), delete: true,
		})
	default:
		return nil, ErrStateCorrupt
	}
	return rows, nil
}

type plannedRelationChanges struct {
	ordinal uint16
	start   uint32
	end     uint32
}

type relationPointSnapshots struct {
	values [replication.MaxRelationsPerBundle]pointSnapshot
	count  uint16
}

// commandPlanScratch is optional caller-owned storage for the bounded raw
// records a plan reads and emits. A batch plan is consumed into its logical
// overlays before the next call reuses these buffers. Singleton planning passes
// nil and retains its existing ownership behavior.
type commandPlanScratch struct {
	authorityRead   []byte
	authorityRecord []byte
	sessionRead     []byte
	slotRead        []byte
	// decodeRead and fixedDecode are used only by CompletionLookupWorkspace,
	// where sessionRead/slotRead alias fixed-capacity arrays and front-compressed
	// point reads decode transiently into decodeRead before copying into them.
	decodeRead                []byte
	fixedDecode               bool
	sessionRecord             []byte
	slotRecord                []byte
	currentValue              []byte
	descriptors               []mutationValueDescriptor
	transactionPayloads       [replication.MaxRelationsPerBundle]TransactionRelationPayloadView
	transactionRelationRecord [replication.MaxRelationsPerBundle][]byte
	transactionPayloadsUsed   int
	transactionRelationUsed   int
	transactionControlRead    []byte
	transactionControlRecord  []byte
	transactionControlKey     [transactionControlStorageKeyBytes]byte
	transactionCommandScopes  []distributedtxn.IntentScope
	transactionControlScopes  []distributedtxn.IntentScope
	transactionRows           []transactionRowMutation
	// logicalValueReads counts mutation before-value reads in the current
	// physical batch. It is retained only as bounded qualification telemetry.
	logicalValueReads uint32
	// physicalBaseValueReads is the subset served by the initial durable user
	// snapshot rather than the in-memory overlay. It proves planning does not
	// reread base values while still counting logical overlay dependencies.
	physicalBaseValueReads uint32
	// logicalValueHashes counts changed, found before-values reduced to fixed
	// descriptors. Equal puts and rejected/no-op mutations must leave it zero.
	logicalValueHashes uint32
	// logicalAfterValueHashes counts changed put values reduced to fixed
	// descriptors. The outer transition digest and overlay consume that one
	// descriptor without hashing command bytes again.
	logicalAfterValueHashes    uint32
	hybridClassificationPasses uint32
	hybridDescriptorRereads    uint32
	// beforeImages stages each described before-image while the normal
	// batch's machine has an armed as-of window; nil otherwise.
	beforeImages      *beforeImageStaging
	refusal           MutationRefusal
	hasRefusal        bool
	captureReturnDocs bool
	returnDocOverflow bool
	returnDocCount    uint16
	returnDocBuf      []byte
}

func resetRetainedBytes(buf []byte, maxRetained int) []byte {
	if cap(buf) > maxRetained {
		return nil
	}
	return buf[:0]
}

func (s *commandPlanScratch) begin() {
	if s != nil {
		s.currentValue = s.currentValue[:0]
		s.descriptors = s.descriptors[:0]
		s.refusal.Reset()
		s.hasRefusal = false
		s.returnDocOverflow = false
		s.returnDocCount = 0
		s.returnDocBuf = s.returnDocBuf[:0]
	}
}

func (s *commandPlanScratch) recordReturnDoc(relation uint16, rowIndex uint32, doc []byte) {
	if s == nil || !s.captureReturnDocs || s.returnDocOverflow {
		return
	}
	next, count, ok := raftmodel.AppendReturnDocEntry(s.returnDocBuf, s.returnDocCount, relation, rowIndex, doc)
	if !ok {
		s.returnDocOverflow = true
		s.returnDocCount = 0
		s.returnDocBuf = s.returnDocBuf[:0]
		return
	}
	s.returnDocBuf = next
	s.returnDocCount = count
}

func (s *commandPlanScratch) release() {
	if s == nil {
		return
	}
	// Non-pointer byte and value-descriptor buffers only reset length (or drop
	// to nil if oversized) without zeroing backing arrays. Pointer-bearing
	// slices/arrays (transactionPayloads, transactionRows, beforeImages) are
	// explicitly cleared for GC safety.
	s.sessionRead = resetRetainedBytes(s.sessionRead, maxNormalBatchRetainedBufferBytes)
	s.authorityRead = resetRetainedBytes(s.authorityRead, maxNormalBatchRetainedBufferBytes)
	s.authorityRecord = resetRetainedBytes(s.authorityRecord, maxNormalBatchRetainedBufferBytes)
	s.slotRead = resetRetainedBytes(s.slotRead, maxNormalBatchRetainedBufferBytes)
	s.decodeRead = resetRetainedBytes(s.decodeRead, maxNormalBatchRetainedBufferBytes)
	s.fixedDecode = false
	s.sessionRecord = resetRetainedBytes(s.sessionRecord, maxNormalBatchRetainedBufferBytes)
	s.slotRecord = resetRetainedBytes(s.slotRecord, maxNormalBatchRetainedBufferBytes)
	s.currentValue = resetRetainedBytes(s.currentValue, maxNormalBatchRetainedBufferBytes)
	s.returnDocBuf = resetRetainedBytes(s.returnDocBuf, raftmodel.MaxNormalApplyReturnDocsBytes)
	s.returnDocCount = 0
	s.returnDocOverflow = false
	s.captureReturnDocs = false
	if cap(s.descriptors) > maxNormalBatchRetainedOverlayEntries {
		s.descriptors = nil
	} else {
		s.descriptors = s.descriptors[:0]
	}
	if s.transactionPayloadsUsed > 0 {
		clear(s.transactionPayloads[:s.transactionPayloadsUsed])
		s.transactionPayloadsUsed = 0
	}
	if s.transactionRelationUsed > 0 {
		for index := 0; index < s.transactionRelationUsed; index++ {
			s.transactionRelationRecord[index] = resetRetainedBytes(
				s.transactionRelationRecord[index], maxNormalBatchRetainedBufferBytes,
			)
		}
		s.transactionRelationUsed = 0
	}
	s.transactionControlRead = resetRetainedBytes(
		s.transactionControlRead, maxNormalBatchRetainedBufferBytes,
	)
	s.transactionControlRecord = resetRetainedBytes(
		s.transactionControlRecord, maxNormalBatchRetainedBufferBytes,
	)
	if len(s.transactionRows) != 0 {
		clear(s.transactionRows)
		s.transactionRows = s.transactionRows[:0]
	}
	if cap(s.transactionRows) > maxNormalBatchRetainedOverlayEntries {
		s.transactionRows = nil
	}
	if cap(s.transactionCommandScopes) > distributedtxn.MaxIntentScopes {
		s.transactionCommandScopes = nil
	} else {
		s.transactionCommandScopes = s.transactionCommandScopes[:0]
	}
	if cap(s.transactionControlScopes) > distributedtxn.MaxIntentScopes {
		s.transactionControlScopes = nil
	} else {
		s.transactionControlScopes = s.transactionControlScopes[:0]
	}
	s.beforeImages = nil
	s.refusal.Reset()
	s.hasRefusal = false
}

func (s *commandPlanScratch) ensureTransactionCommandScopes() []distributedtxn.IntentScope {
	if cap(s.transactionCommandScopes) < distributedtxn.MaxIntentScopes {
		s.transactionCommandScopes = make([]distributedtxn.IntentScope, distributedtxn.MaxIntentScopes)
	} else {
		s.transactionCommandScopes = s.transactionCommandScopes[:distributedtxn.MaxIntentScopes]
	}
	return s.transactionCommandScopes
}

func (s *commandPlanScratch) ensureTransactionControlScopes() []distributedtxn.IntentScope {
	if cap(s.transactionControlScopes) < distributedtxn.MaxIntentScopes {
		s.transactionControlScopes = make([]distributedtxn.IntentScope, distributedtxn.MaxIntentScopes)
	} else {
		s.transactionControlScopes = s.transactionControlScopes[:distributedtxn.MaxIntentScopes]
	}
	return s.transactionControlScopes
}

func (s *commandPlanScratch) appendSessionRecord(
	record SessionRecord,
) ([]byte, error) {
	if s == nil {
		return AppendSessionRecord(nil, record)
	}
	encoded, err := AppendSessionRecord(s.sessionRecord[:0], record)
	if err == nil {
		s.sessionRecord = encoded
	}
	return encoded, err
}

func (s *commandPlanScratch) appendAuthorityBinding(
	tenant []byte, clientID replication.ID128, class replication.CommandAuthorityClass,
) ([]byte, error) {
	if s == nil {
		return AppendAuthorityBinding(nil, tenant, clientID, class)
	}
	encoded, err := AppendAuthorityBinding(s.authorityRecord[:0], tenant, clientID, class)
	if err == nil {
		s.authorityRecord = encoded
	}
	return encoded, err
}

func (s *commandPlanScratch) appendSessionSlot(
	slot SessionSlot,
) ([]byte, error) {
	if s == nil {
		return AppendSessionSlot(nil, slot)
	}
	encoded, err := AppendSessionSlot(s.slotRecord[:0], slot)
	if err == nil {
		s.slotRecord = encoded
	}
	return encoded, err
}

func (m *Machine) releaseMutationPlan() {
	if len(m.mutationPlan) != 0 {
		clear(m.mutationPlan)
		m.mutationPlan = m.mutationPlan[:0]
	}
	if len(m.bundlePlan) != 0 {
		clear(m.bundlePlan)
		m.bundlePlan = m.bundlePlan[:0]
	}
	m.bundleRelations = m.bundleRelations[:0]
	m.canonicalMutations.release()
}

// pointSnapshot is the planning capability. It exposes point reads plus one
// session-prefix existence probe used only by Open/Release orphan checks; it
// cannot perform an arbitrary table scan. Keeping the wrapper concrete
// also lets hot point reads inline without interface escapes.
type pointSnapshot struct {
	value   *durable.Snapshot
	live    *durable.Table
	overlay *logicalOverlay
}

func (s pointSnapshot) appendRaw(dst []byte, key []byte) ([]byte, bool, error) {
	if s.overlay != nil {
		return s.overlay.appendRaw(dst, key)
	}
	if s.live != nil {
		return s.live.AppendDocument(dst, key)
	}
	if s.value == nil {
		return dst, false, ErrInconsistentSnapshot
	}
	return s.value.AppendDocument(dst, key)
}

func (s pointSnapshot) rangePrefixRaw(
	prefix []byte,
	visit func(key, value []byte) error,
) error {
	if s.overlay != nil {
		return s.overlay.rangePrefixRaw(prefix, visit)
	}
	if s.live != nil {
		// The current range is ordered: stop at the first key past the
		// prefix instead of walking the rest of the table.
		err := s.live.RangeRawCurrent(func(key, value []byte) error {
			if bytes.HasPrefix(key, prefix) {
				return visit(key, value)
			}
			if bytes.Compare(key, prefix) > 0 {
				return errPastRangePrefix
			}
			return nil
		})
		if errors.Is(err, errPastRangePrefix) {
			return nil
		}
		return err
	}
	if s.value == nil {
		return ErrInconsistentSnapshot
	}
	return s.value.RangePrefixRaw(prefix, visit)
}

func (s pointSnapshot) appendRawForPlan(
	key []byte,
	scratch *commandPlanScratch,
) ([]byte, bool, error) {
	if scratch == nil {
		return s.appendRaw(nil, key)
	}
	scratch.logicalValueReads++
	var appended []byte
	var found bool
	var err error
	if s.overlay != nil {
		appended, found, err = s.overlay.appendRawTracked(
			scratch.currentValue[:0], key, &scratch.physicalBaseValueReads,
		)
	} else {
		appended, found, err = s.appendRaw(scratch.currentValue[:0], key)
	}
	if err != nil {
		return nil, false, err
	}
	scratch.currentValue = appended
	return appended, found, nil
}

func (s pointSnapshot) hasRawPrefix(prefix []byte) (bool, error) {
	found := false
	visit := func(_, _ []byte) error {
		found = true
		return errStopSessionPrefix
	}
	var err error
	if s.overlay != nil {
		err = s.overlay.rangePrefixRaw(prefix, visit)
	} else {
		err = s.rangePrefixRaw(prefix, visit)
	}
	if errors.Is(err, errStopSessionPrefix) {
		return true, nil
	}
	return found, err
}

func (s pointSnapshot) rangeSessionSlots(
	digest [sha256.Size]byte,
	visit func(key, value []byte) error,
) error {
	if digest == ([sha256.Size]byte{}) {
		return ErrSessionCorrupt
	}
	var prefix [1 + sha256.Size]byte
	prefix[0] = 2
	copy(prefix[1:], digest[:])
	if s.overlay != nil {
		return s.overlay.rangePrefixRaw(prefix[:], visit)
	}
	return s.rangePrefixRaw(prefix[:], visit)
}

func (s pointSnapshot) rangeRouteGateResults(
	digest [sha256.Size]byte,
	retryWindow uint16,
	visit func(key, value []byte) error,
) error {
	var prefix [1 + sha256.Size]byte
	prefix[0] = routeGateResultPrefix
	copy(prefix[1:], digest[:])
	if s.overlay != nil || s.value != nil {
		return s.rangePrefixRaw(prefix[:], visit)
	}
	if s.live == nil {
		return ErrInconsistentSnapshot
	}
	// Live tables have no prefix seek, so probe slots directly to stay O(R)
	// rather than walking unrelated session rows.
	var buffer [routeGateResultBytes]byte
	for slot := uint16(0); slot < retryWindow; slot++ {
		key, err := routeGateResultStorageKey(digest, slot)
		if err != nil {
			return err
		}
		raw, found, err := s.appendRaw(buffer[:0], key[:])
		if err != nil {
			return err
		}
		if !found {
			continue
		}
		if err := visit(key[:], raw); err != nil {
			return err
		}
	}
	return nil
}

func ensureNoAuthoritySessionRows(snapshot pointSnapshot, tenant []byte,
	clientID replication.ID128, retryWindow uint16, scope ...replication.CommandAuthorityClass) error {
	return ensureNoAuthoritySessionRowsScratch(snapshot, tenant, clientID, retryWindow, nil, scope...)
}

func ensureNoAuthoritySessionRowsScratch(snapshot pointSnapshot, tenant []byte,
	clientID replication.ID128, retryWindow uint16, scratch *commandPlanScratch,
	scope ...replication.CommandAuthorityClass) error {
	var dst []byte
	if scratch != nil {
		dst = scratch.sessionRead[:0]
	}
	if len(scope) == 1 && replication.IsScopedSessionAuthority(scope[0]) {
		digest := SessionKey(scope[0], tenant, clientID)
		key := SessionStorageKey(digest)
		record, found, err := snapshot.appendRaw(dst, key[:])
		if scratch != nil {
			scratch.sessionRead = record
		}
		if err != nil {
			return err
		}
		if found {
			return fmt.Errorf("%w: scoped session without binding", ErrSessionCorrupt)
		}
		return ensureNoSessionSlots(snapshot, digest, retryWindow)
	}
	for _, class := range [...]replication.CommandAuthorityClass{
		replication.CommandAuthorityData, replication.CommandAuthorityTopology,
		replication.CommandAuthorityMembershipStableData,
	} {
		digest := SessionKey(class, tenant, clientID)
		key := SessionStorageKey(digest)
		record, found, err := snapshot.appendRaw(dst, key[:])
		if scratch != nil {
			scratch.sessionRead = record
			dst = record[:0]
		}
		if err != nil {
			return err
		}
		if found {
			return fmt.Errorf("%w: session without authority binding", ErrSessionCorrupt)
		}
		if err := ensureNoSessionSlots(snapshot, digest, retryWindow); err != nil {
			return err
		}
	}
	return nil
}

func sessionAt(
	snapshot pointSnapshot,
	key [33]byte,
	scratch *commandPlanScratch,
) (SessionView, bool, error) {
	var dst []byte
	decodeCopy := false
	if scratch != nil {
		dst = scratch.sessionRead[:0]
		if scratch.fixedDecode && cap(scratch.decodeRead) != 0 {
			dst = scratch.decodeRead[:0]
			decodeCopy = true
		}
	}
	record, found, err := snapshot.appendRaw(dst, key[:])
	if err != nil || !found {
		return SessionView{}, found, err
	}
	if scratch != nil {
		if decodeCopy {
			if len(record) > cap(scratch.sessionRead) {
				return SessionView{}, false, ErrSessionCorrupt
			}
			scratch.sessionRead = append(scratch.sessionRead[:0], record...)
			record = scratch.sessionRead
		} else {
			scratch.sessionRead = record
		}
	}
	view, err := OpenSessionRecord(record)
	if err != nil {
		return SessionView{}, false, err
	}
	if key != SessionStorageKey(view.Digest) {
		return SessionView{}, false, fmt.Errorf("%w: session storage key mismatch", ErrSessionCorrupt)
	}
	return view, true, nil
}

func authorityBindingAt(snapshot pointSnapshot, key [33]byte,
	scratch *commandPlanScratch) (AuthorityBindingView, bool, error) {
	var dst []byte
	if scratch != nil {
		dst = scratch.authorityRead[:0]
	}
	record, found, err := snapshot.appendRaw(dst, key[:])
	if err != nil || !found {
		return AuthorityBindingView{}, found, err
	}
	if scratch != nil {
		scratch.authorityRead = record
	}
	view, err := OpenAuthorityBinding(record)
	if err != nil || key != AuthorityBindingStorageKey(view.Digest) {
		return AuthorityBindingView{}, false,
			errors.Join(err, fmt.Errorf("%w: authority storage key", ErrSessionCorrupt))
	}
	return view, true, nil
}

func sessionSlotAt(
	snapshot pointSnapshot,
	key [35]byte,
	scratch *commandPlanScratch,
) (SessionSlotView, bool, error) {
	var dst []byte
	decodeCopy := false
	if scratch != nil {
		dst = scratch.slotRead[:0]
		if scratch.fixedDecode && cap(scratch.decodeRead) != 0 {
			dst = scratch.decodeRead[:0]
			decodeCopy = true
		}
	}
	record, found, err := snapshot.appendRaw(dst, key[:])
	if err != nil || !found {
		return SessionSlotView{}, found, err
	}
	if scratch != nil {
		if decodeCopy {
			if len(record) > cap(scratch.slotRead) {
				return SessionSlotView{}, false, ErrSessionCorrupt
			}
			scratch.slotRead = append(scratch.slotRead[:0], record...)
			record = scratch.slotRead
		} else {
			scratch.slotRead = record
		}
	}
	view, err := OpenSessionSlot(record)
	if err != nil {
		return SessionSlotView{}, false, err
	}
	want, err := SessionSlotStorageKey(view.SessionDigest, view.Slot)
	if err != nil || key != want {
		return SessionSlotView{}, false, fmt.Errorf("%w: slot storage key mismatch", ErrSessionCorrupt)
	}
	return view, true, nil
}

func ensureNoSessionSlots(
	snapshot pointSnapshot,
	digest [sha256.Size]byte,
	retryWindow uint16,
) error {
	if retryWindow == 0 || retryWindow > MaxSessionRetryWindow {
		return ErrSessionCorrupt
	}
	var prefix [1 + sha256.Size]byte
	prefix[0] = 2
	copy(prefix[1:], digest[:])
	found, err := snapshot.hasRawPrefix(prefix[:])
	if err != nil {
		return err
	}
	if found {
		return fmt.Errorf("%w: orphan session slot", ErrSessionCorrupt)
	}
	return nil
}
