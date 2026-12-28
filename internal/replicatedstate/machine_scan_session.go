package replicatedstate

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"math"
	"slices"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/replication"
)

type scannedSession struct {
	epoch          uint64
	highSequence   uint64
	leaseDeadline  int64
	physicalSlots  uint16
	retryWindow    uint16
	status         SessionStatus
	authorityClass replication.CommandAuthorityClass
	tenantOffset   uint32
	tenantBytes    uint8
	clientID       replication.ID128
	seenSlots      uint16
	bindingClass   replication.CommandAuthorityClass
	bindingSeen    bool
	latestSeen     bool
	latestResult   uint32
	order          sessionAppliedOrder
}

// Lapse rows sort before the session headers they index; each is checked
// against its header once the scan has seen every header.
type scannedLapse struct {
	deadline int64
	digest   [sha256.Size]byte
	epoch    uint64
}

// Headers precede slots and bindings. Tenant bytes are copied into one arena
// because RangeRaw may reuse its value buffer on the very next row.
type sessionImageScanner struct {
	headers     rsFlatTable[[sha256.Size]byte, scannedSession]
	identities  rsFlatTable[[sha256.Size]byte, [sha256.Size]byte]
	tenantArena []byte
	epochs      []uint64
	lapses      []scannedLapse
	lapsing     uint64
	fences      rsFlatTable[[18]byte, sessionFence]
	fenceRefs   rsFlatTable[[18]byte, uint64]
	unfenced    uint64
	slots       uint64
	bindings    uint64
}

func (s *sessionImageScanner) init(state *State) {
	s.headers.initCap(int(state.SessionCount))
	s.identities.initCap(int(state.SessionCount))
	s.tenantArena = make([]byte, 0, int(state.SessionCount)*16)
	s.epochs = make([]uint64, 0, int(state.SessionCount))
	s.fences.initCap(int(state.HistoricalFenceCount))
	s.fenceRefs.initCap(int(state.HistoricalFenceCount))
}

func (s *sessionImageScanner) observeFence(state *State, key, value []byte) error {
	if uint64(s.fences.len()) >= state.HistoricalFenceCount {
		return ErrSessionCorrupt
	}
	f, err := openSessionFence(value)
	if err != nil || !validHistoricalSessionFence(*state, f) {
		return ErrSessionCorrupt
	}
	want := sessionFenceKey(f.routing, f.generation)
	if !bytes.Equal(key, want[:]) {
		return ErrSessionCorrupt
	}
	s.fences.set(want, f, rsFenceKeyHash)
	return nil
}

func (s *sessionImageScanner) observeLapse(state *State, key, value []byte) error {
	if uint64(len(s.lapses)) >= state.ExecutionSessionLapseCount {
		return fmt.Errorf("%w: execution-session lapse row", ErrSessionCorrupt)
	}
	deadline, digest, epoch, err := openExecutionSessionLapseRow(key, value)
	if err != nil {
		return err
	}
	if s.lapses == nil {
		s.lapses = make([]scannedLapse, 0, int(min(state.ExecutionSessionLapseCount, uint64(1024))))
	}
	s.lapses = append(s.lapses, scannedLapse{deadline: deadline, digest: digest, epoch: epoch})
	return nil
}

func (s *sessionImageScanner) observeHeader(state *State, key, value []byte, maxSessions uint64, retryWindow uint16) error {
	view, err := OpenSessionRecord(value)
	if err != nil {
		return err
	}
	want := SessionStorageKey(view.Digest)
	if !bytes.Equal(key, want[:]) || view.RetryWindow != retryWindow ||
		view.ClientEpoch > state.SessionEpochHighWater {
		return fmt.Errorf("%w: session header", ErrSessionCorrupt)
	}
	if s.headers.has(view.Digest, rsSHA256Hash) {
		return fmt.Errorf("%w: duplicate session", ErrSessionCorrupt)
	}
	if uint64(s.headers.len()) >= maxSessions {
		return fmt.Errorf("%w: session count exceeds configured bound", ErrSessionCorrupt)
	}
	stableDigest := sessionAuthorityIdentityKey(view.AuthorityClass, view.Tenant, view.ClientID)
	if s.identities.has(stableDigest, rsSHA256Hash) ||
		len(s.tenantArena) > math.MaxInt32-len(view.Tenant) {
		return fmt.Errorf("%w: duplicate or excessive stable identity", ErrSessionCorrupt)
	}
	offset := len(s.tenantArena)
	s.tenantArena = append(s.tenantArena, view.Tenant...)
	s.headers.set(view.Digest, scannedSession{
		epoch: view.ClientEpoch, authorityClass: view.AuthorityClass,
		tenantOffset: uint32(offset), tenantBytes: uint8(len(view.Tenant)),
		clientID:     view.ClientID,
		highSequence: view.HighSequence, leaseDeadline: view.LeaseDeadlineUnixNano,
		physicalSlots: view.PhysicalSlotCount,
		retryWindow:   view.RetryWindow, status: view.Status,
	}, rsSHA256Hash)
	s.identities.set(stableDigest, view.Digest, rsSHA256Hash)
	s.epochs = append(s.epochs, view.ClientEpoch)

	if executionSessionLapses(view.AuthorityClass, view.LeaseDeadlineUnixNano) {
		s.lapsing++
	}
	return nil
}

func (s *sessionImageScanner) observeSlot(state *State, key, value []byte) error {
	view, err := OpenSessionSlot(value)
	if err != nil {
		return err
	}
	want, err := SessionSlotStorageKey(view.SessionDigest, view.Slot)
	if err != nil || !bytes.Equal(key, want[:]) {
		return fmt.Errorf("%w: slot key mismatch", ErrSessionCorrupt)
	}
	summary, ok := s.headers.get(view.SessionDigest, rsSHA256Hash)
	if !ok || view.Slot >= summary.physicalSlots {
		return fmt.Errorf("%w: slot outside session header", ErrSessionCorrupt)
	}
	// RangeRaw emits each live KV key once in bytewise order. The exact
	// key/value round trip above therefore makes every increment a
	// distinct slot ordinal. Since each ordinal is also below
	// physicalSlots, the exact count checked after the scan proves the
	// complete [0, physicalSlots) set without a per-session bitmap.
	summary.seenSlots++
	if err := validateStoredSessionSlot(*state, view, sessionFenceLookup{fences: &s.fences}); err != nil {
		return err
	}
	if view.ResultCode == ResultStaleFence {
		s.unfenced++
	} else if view.RoutingVersion != state.Binding.RoutingVersion || view.RouteGeneration != state.Binding.RouteGeneration {
		fk := sessionFenceKey(view.RoutingVersion, view.RouteGeneration)
		s.fenceRefs.set(fk, s.fenceRefs.getOrZero(fk, rsFenceKeyHash)+1, rsFenceKeyHash)
	}
	if err := validateSessionSlotAgainstHeader(SessionView{
		Digest: view.SessionDigest,
		SessionRecord: SessionRecord{
			ClientEpoch: summary.epoch, AuthorityClass: summary.authorityClass,
			HighSequence: summary.highSequence, RetryWindow: summary.retryWindow,
			LeaseDeadlineUnixNano: summary.leaseDeadline,
			PhysicalSlotCount:     summary.physicalSlots, Status: summary.status,
		},
	}, view); err != nil {
		return err
	}
	if err := summary.order.observe(summary.highSequence, summary.retryWindow, view); err != nil {
		return err
	}
	if view.ClientSequence == summary.highSequence {
		summary.latestSeen = true
		summary.latestResult = view.ResultCode
	}
	s.headers.set(view.SessionDigest, summary, rsSHA256Hash)
	s.slots++
	return nil
}

func (s *sessionImageScanner) observeBinding(key, value []byte, maxSessions uint64) error {
	view, err := OpenAuthorityBinding(value)
	want := AuthorityBindingStorageKey(view.Digest)
	if err != nil || !bytes.Equal(key, want[:]) {
		return errors.Join(err, fmt.Errorf("%w: authority binding key", ErrSessionCorrupt))
	}

	// A binding lives exactly as long as its session. OpenSessionRecord
	// already verified the session digest. After matching the tenant and
	// client, remember the bound class directly on that session.
	sessionDigest, active := s.identities.get(view.Digest, rsSHA256Hash)
	if !active {
		return fmt.Errorf("%w: authority binding without session", ErrSessionCorrupt)
	}
	summary := s.headers.getOrZero(sessionDigest, rsSHA256Hash)
	if summary.bindingSeen || s.bindings >= maxSessions {
		return fmt.Errorf("%w: duplicate or excessive authority binding", ErrSessionCorrupt)
	}
	start := int(summary.tenantOffset)
	end := start + int(summary.tenantBytes)
	if end > len(s.tenantArena) || summary.clientID != view.ClientID ||
		!bytes.Equal(s.tenantArena[start:end], view.Tenant) {
		return fmt.Errorf("%w: authority identity collision", ErrSessionCorrupt)
	}
	summary.bindingClass = view.AuthorityClass
	summary.bindingSeen = true
	s.headers.set(sessionDigest, summary, rsSHA256Hash)
	s.bindings++
	return nil
}

func (s *sessionImageScanner) checkCounts(state *State, pins *rsFlatTable[executionpin.PinID, *scannedExecutionPin]) error {
	if uint64(s.headers.len()) != state.SessionCount || s.slots != state.SessionSlotCount ||
		s.bindings != state.AuthorityBindingCount {
		return fmt.Errorf("%w: session row counts", ErrStateCorrupt)
	}
	// Every execution session that holds no pin has exactly one lapse row,
	// naming its own deadline and epoch; no other row exists.
	if uint64(len(s.lapses)) != state.ExecutionSessionLapseCount || s.lapsing != state.ExecutionSessionLapseCount {
		return fmt.Errorf("%w: execution-session lapse rows", ErrSessionCorrupt)
	}
	for _, lapse := range s.lapses {
		summary, ok := s.headers.get(lapse.digest, rsSHA256Hash)
		if !ok || summary.epoch != lapse.epoch || summary.leaseDeadline != lapse.deadline ||
			!executionSessionLapses(summary.authorityClass, summary.leaseDeadline) {
			return fmt.Errorf("%w: execution-session lapse row", ErrSessionCorrupt)
		}
	}
	if err := checkExecutionPinHolders(&s.headers, pins); err != nil {
		return err
	}
	var historicalSlots uint64
	for i := range s.fences.slots {
		if !s.fences.slots[i].used {
			continue
		}
		key, f := s.fences.slots[i].key, s.fences.slots[i].val
		if s.fenceRefs.getOrZero(key, rsFenceKeyHash) != f.refs || historicalSlots > math.MaxUint64-f.refs {
			return ErrSessionCorrupt
		}
		historicalSlots += f.refs
	}
	if uint64(s.fences.len()) != state.HistoricalFenceCount || historicalSlots != state.HistoricalFenceSlots || s.unfenced != state.UnfencedSessionSlots {
		return fmt.Errorf("%w: fence reference counts", ErrSessionCorrupt)
	}
	return nil
}

func (s *sessionImageScanner) checkRings() error {
	// Session epochs are shard-wide unique apply indices. Sorting costs
	// eight bytes per active session without retaining a second digest map.
	slices.Sort(s.epochs)
	for i := 1; i < len(s.epochs); i++ {
		if s.epochs[i-1] == s.epochs[i] {
			return fmt.Errorf("%w: duplicate session epoch", ErrSessionCorrupt)
		}
	}
	for i := range s.identities.slots {
		if !s.identities.slots[i].used {
			continue
		}
		authorityDigest, sessionDigest := s.identities.slots[i].key, s.identities.slots[i].val
		summary := s.headers.getOrZero(sessionDigest, rsSHA256Hash)
		if !summary.bindingSeen || summary.bindingClass != summary.authorityClass {
			return fmt.Errorf("%w: session authority binding digest=%x class=%d",
				ErrSessionCorrupt, authorityDigest, summary.authorityClass)
		}
	}
	for i := range s.headers.slots {
		if !s.headers.slots[i].used {
			continue
		}
		summary := s.headers.slots[i].val
		// OpenSessionRecord requires physicalSlots == min(highSequence, retryWindow).
		if summary.seenSlots != summary.physicalSlots || !summary.latestSeen ||
			summary.order.finish(summary.highSequence, summary.retryWindow) != nil ||
			summary.status == SessionRetired && !isSessionTerminalResult(summary.latestResult) ||
			summary.status == SessionActive && isSessionTerminalResult(summary.latestResult) ||
			summary.latestResult == ResultSessionRevoked && summary.leaseDeadline != 0 ||
			summary.latestResult == ResultSessionRetired && summary.leaseDeadline == 0 {
			return fmt.Errorf("%w: incomplete session ring", ErrSessionCorrupt)
		}
	}
	return nil
}

func validateStoredSessionSlot(state State, slot SessionSlotView, lookup sessionFenceLookup) error {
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
			f, err := lookup.get(state, slot.RoutingVersion, slot.RouteGeneration)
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
