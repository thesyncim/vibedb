package replicatedstate

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/replication"
)

// An execution session (CommandAuthorityExecutionSession) exists to give one
// gateway exact-retry answers for the execution-pin commands it proposes for
// one request. Its lifetime is a function of replicated state alone:
//
//   - While no active pin names it as holder, its header carries a lapse
//     deadline on the group's replicated commit clock, ExecutionSessionLapse
//     after the entry that opened it, and a lapse row orders it by that
//     deadline. Every session Open reclaims up to maxLapsedReclaimsPerOpen
//     sessions whose deadline the Open's entry clock has reached.
//   - Once a pin command it proposed installs a lease, the pin record names it
//     (HolderSession, HolderEpoch), its header deadline becomes
//     executionSessionHeldDeadline and its lapse row goes away. The entry that
//     moves the lease to another session, or releases the pin, reclaims it.
//
// Reclaim deletes the header, every slot, the scoped authority binding and
// the lapse row in the entry that decides it. The session epoch high-water
// already covers the reclaimed epoch, so any later command naming it, an
// exact retry included, is refused with ErrRetryRetired and never applies.

// ExecutionSessionLapse is how long, in replicated commit-clock nanoseconds,
// an execution session that holds no pin lives after its Open. It is twice the
// longest execution-pin lease term, so a session opened to take over a lease
// outlives the lease it waits for.
const ExecutionSessionLapse = int64(2 * executionpin.MaxLeaseTermNanos)

// executionSessionHeldDeadline is the header deadline of an execution session
// whose lifetime is its pin's: it holds, or held, the pin's lease.
const executionSessionHeldDeadline = int64(math.MaxInt64)

// maxLapsedReclaimsPerOpen bounds the lapsed sessions one Open reclaims. Two
// per Open drains a backlog while every Open adds at most one session.
const maxLapsedReclaimsPerOpen = 2

// The lapse row is {0, 2} || deadline (big-endian) || session digest, with the
// session epoch as its value. It sorts after the state row and the historical
// fences and before every session row, so an ordered scan reaches the earliest
// deadline after O(historical fences) rows.
const (
	executionSessionLapseKeyBytes   = 2 + 8 + sha256.Size
	executionSessionLapseValueBytes = 8
)

var executionSessionLapsePrefix = [...]byte{0, 2}

var errStopLapseScan = errors.New("replicatedstate: stop lapse scan")

func executionSessionLapseKey(deadline int64, digest [sha256.Size]byte) [executionSessionLapseKeyBytes]byte {
	var key [executionSessionLapseKeyBytes]byte
	copy(key[:2], executionSessionLapsePrefix[:])
	binary.BigEndian.PutUint64(key[2:10], uint64(deadline))
	copy(key[10:], digest[:])
	return key
}

func isExecutionSessionLapseKey(key []byte) bool {
	return len(key) == executionSessionLapseKeyBytes &&
		key[0] == executionSessionLapsePrefix[0] && key[1] == executionSessionLapsePrefix[1]
}

// openExecutionSessionLapseRow validates one lapse row's shape.
func openExecutionSessionLapseRow(key, value []byte) (int64, [sha256.Size]byte, uint64, error) {
	var digest [sha256.Size]byte
	if !isExecutionSessionLapseKey(key) || len(value) != executionSessionLapseValueBytes {
		return 0, digest, 0, fmt.Errorf("%w: execution-session lapse row", ErrSessionCorrupt)
	}
	deadline := binary.BigEndian.Uint64(key[2:10])
	copy(digest[:], key[10:])
	epoch := binary.LittleEndian.Uint64(value)
	if deadline == 0 || deadline >= uint64(executionSessionHeldDeadline) ||
		digest == ([sha256.Size]byte{}) || epoch == 0 {
		return 0, digest, 0, fmt.Errorf("%w: execution-session lapse row", ErrSessionCorrupt)
	}
	return int64(deadline), digest, epoch, nil
}

func appendExecutionSessionLapseValue(epoch uint64) []byte {
	value := make([]byte, executionSessionLapseValueBytes)
	binary.LittleEndian.PutUint64(value, epoch)
	return value
}

// executionSessionLapses reports whether a session header carries a lapse
// deadline and therefore a lapse row.
func executionSessionLapses(class replication.CommandAuthorityClass, deadline int64) bool {
	return class == replication.CommandAuthorityExecutionSession && deadline != executionSessionHeldDeadline
}

// executionSessionReturnDeadline is the lapse deadline of a holder session
// whose pin a terminal transition through that same session ended at clock:
// ExecutionSessionLapse later, saturated below the held deadline.
func executionSessionReturnDeadline(clock hlc.Timestamp) int64 {
	if deadline, ok := executionSessionLapseDeadline(clock); ok {
		return deadline
	}
	return executionSessionHeldDeadline - 1
}

// executionSessionLapseDeadline is the deadline an execution session opened
// by an entry at clock receives.
func executionSessionLapseDeadline(clock hlc.Timestamp) (int64, bool) {
	if clock.WallTime < 0 || clock.WallTime >= executionSessionHeldDeadline-ExecutionSessionLapse {
		return 0, false
	}
	return clock.WallTime + ExecutionSessionLapse, true
}

// sessionReclaimVictim is one session an entry deletes whole: its fence
// accounting reads every slot before the entry writes.
type sessionReclaimVictim struct {
	digest [sha256.Size]byte
	slots  uint16
}

// sessionReclaimCounts are the state counters whole-session reclaim removes.
type sessionReclaimCounts struct {
	sessions, slots, bindings, lapses uint64
}

func applySessionReclaimCounts(next *State, counts sessionReclaimCounts) error {
	if next == nil || next.SessionCount < counts.sessions || next.SessionSlotCount < counts.slots ||
		next.AuthorityBindingCount < counts.bindings || next.ExecutionSessionLapseCount < counts.lapses {
		return ErrSessionCorrupt
	}
	next.SessionCount -= counts.sessions
	next.SessionSlotCount -= counts.slots
	next.AuthorityBindingCount -= counts.bindings
	next.ExecutionSessionLapseCount -= counts.lapses
	return nil
}

// planExecutionSessionReclaim appends the deletion of the execution session
// (digest, epoch) to rows: header, every slot, scoped authority binding and
// lapse row. A session that no longer exists, or exists at another epoch, is
// left alone and reported as not found.
func planExecutionSessionReclaim(
	snapshot pointSnapshot,
	digest [sha256.Size]byte,
	epoch uint64,
	rows []transactionRowMutation,
	counts *sessionReclaimCounts,
) ([]transactionRowMutation, sessionReclaimVictim, bool, error) {
	if digest == ([sha256.Size]byte{}) || epoch == 0 || counts == nil {
		return rows, sessionReclaimVictim{}, false, ErrSessionCorrupt
	}
	key := SessionStorageKey(digest)
	session, found, err := sessionAt(snapshot, key, nil)
	if err != nil || !found || session.ClientEpoch != epoch {
		return rows, sessionReclaimVictim{}, false, err
	}
	if session.Digest != digest || session.AuthorityClass != replication.CommandAuthorityExecutionSession {
		return rows, sessionReclaimVictim{}, false, fmt.Errorf("%w: reclaimed session is not an execution session", ErrSessionCorrupt)
	}
	rows = append(rows, newTransactionDelete(bytes.Clone(key[:])))
	for slot := uint16(0); slot < session.PhysicalSlotCount; slot++ {
		slotKey, keyErr := SessionSlotStorageKey(digest, slot)
		if keyErr != nil {
			return rows, sessionReclaimVictim{}, false, keyErr
		}
		rows = append(rows, newTransactionDelete(bytes.Clone(slotKey[:])))
	}
	authority := AuthorityBindingStorageKey(
		sessionAuthorityIdentityKey(session.AuthorityClass, session.Tenant, session.ClientID),
	)
	rows = append(rows, newTransactionDelete(bytes.Clone(authority[:])))
	if executionSessionLapses(session.AuthorityClass, session.LeaseDeadlineUnixNano) {
		lapse := executionSessionLapseKey(session.LeaseDeadlineUnixNano, digest)
		rows = append(rows, newTransactionDelete(bytes.Clone(lapse[:])))
		counts.lapses++
	}
	counts.sessions++
	counts.slots += uint64(session.PhysicalSlotCount)
	counts.bindings++
	return rows, sessionReclaimVictim{digest: digest, slots: session.PhysicalSlotCount}, true, nil
}

// executionSessionReclaimDocuments and executionSessionReclaimBytes bound
// the system rows one whole-session reclaim adds: header, every slot,
// binding and lapse row deleted, and one rewritten historical fence per slot.
func executionSessionReclaimDocuments(slots uint16) int { return 4 + 2*int(slots) }

func executionSessionReclaimBytes(slots uint16) int {
	return 2*(sha256.Size+1) + executionSessionLapseKeyBytes +
		int(slots)*(sha256.Size+3+len(sessionFenceKey(0, 0))+sessionFenceBytes)
}

// executionSessionReclaimFloor bounds the documents of the compact-profile
// entries that carry a whole-session reclaim, with one to spare: an Open with
// one lapsed session (sessionOpenBaseDocuments plus the reclaim), and a pin
// transition with the previous holder's session (state, header, slot, lapse
// row, pin record, active row, the replaced slot's fence and a capture, plus
// the reclaim), each 2*retryWindow+10. The fused terminal ledger entry that
// reclaims a released pin's holder writes the head, terminal and pin record,
// deletes the prepared terminal, schema-pin release, active-pin and
// open-request rows, and publishes state, plus a capture and a holder reclaim
// without a lapse row (2*slots+2): at most 2*retryWindow+11, within this
// floor; it runs only on a request-ledger group, whose profile also holds
// MaxDistinctMutations+1 documents and a request-ledger command's bytes.
func executionSessionReclaimFloor(retryWindow uint16) int {
	return 2*int(retryWindow) + 11
}

// sessionOpenBaseDocuments and sessionOpenBaseBytes bound an Open's own rows:
// state, header, opening slot, authority binding, lapse row and a capture.
const sessionOpenBaseDocuments = 6

func sessionOpenBaseBytes() int {
	return len(stateKey) + MaxStateEnvelopeBytes +
		sha256.Size + 1 + MaxAuthorityBindingBytes +
		sha256.Size + 1 + MaxSessionRecordBytes +
		sha256.Size + 3 + MaxSessionSlotRecordBytes +
		executionSessionLapseKeyBytes + executionSessionLapseValueBytes
}

// executionSessionApplySemantics names the execution-session lifetime rules
// apply follows. executionSessionContractFrame binds it, with the values that
// decide those rules, into the apply contract, so two builds that differ in
// any of them cannot apply one group's log.
const executionSessionApplySemantics = "execution-session-lapse-rows-counted-by-state;" +
	"lapse-deadline-from-open-entry-commit-clock;holder-session-never-lapses;" +
	"takeover-and-terminal-reclaim-the-previous-holder-session;" +
	"terminal-through-holder-returns-it-to-the-lapse-clock;" +
	"accepted-open-reclaims-lapsed-in-deadline-digest-order;refused-open-reclaims-nothing;" +
	"lapse-reclaim-budget-is-the-compact-system-profile-of-the-retry-window;" +
	"execution-session-pin-transition-controller-is-its-authority-node"

var executionSessionApplySemanticsDigest = sha256.Sum256([]byte(executionSessionApplySemantics))

const executionSessionContractFrameBytes = sha256.Size + 8 + 2 + 8 + 8

// executionSessionContractFrame is the apply-contract frame of the
// execution-session rules at retryWindow: the semantics digest, the lapse
// term, the per-Open reclaim count and the lapse-reclaim budget.
func executionSessionContractFrame(retryWindow uint16) ([executionSessionContractFrameBytes]byte, bool) {
	var frame [executionSessionContractFrameBytes]byte
	documents, budgetBytes, ok := lapsedReclaimBudget(retryWindow)
	if !ok || documents < 0 || budgetBytes < 0 {
		return frame, false
	}
	copy(frame[:sha256.Size], executionSessionApplySemanticsDigest[:])
	binary.LittleEndian.PutUint64(frame[32:40], uint64(ExecutionSessionLapse))
	binary.LittleEndian.PutUint16(frame[40:42], maxLapsedReclaimsPerOpen)
	binary.LittleEndian.PutUint64(frame[42:50], uint64(documents))
	binary.LittleEndian.PutUint64(frame[50:58], uint64(budgetBytes))
	return frame, true
}

// lapsedReclaimBudget is the documents and bytes one Open may spend on lapsed
// sessions: what the minimum compact system profile leaves after the Open's
// own rows. Every replica's hidden collection and transaction limits are at
// least that profile, and it is a function of the retry window alone, which
// the apply contract binds; a replica with larger local limits therefore
// reclaims exactly what every other replica reclaims. It always holds one
// full-ring session.
func lapsedReclaimBudget(retryWindow uint16) (int, int64, bool) {
	profile, ok := RequiredSystemCollectionLimits(retryWindow, false)
	if !ok {
		return 0, 0, false
	}
	return profile.MaxDistinctMutations - sessionOpenBaseDocuments,
		int64(profile.MaxBatchBytes) - int64(sessionOpenBaseBytes()), true
}

// planLapsedExecutionSessionReclaim reclaims, in deadline order, up to
// maxLapsedReclaimsPerOpen execution sessions whose lapse deadline the
// entry's clock has reached, and only as many as lapsedReclaimBudget holds.
// It never reclaims exclude, the session the entry itself opens.
func (m *Machine) planLapsedExecutionSessionReclaim(
	snapshot pointSnapshot,
	clock hlc.Timestamp,
	exclude [sha256.Size]byte,
	plan commandPlan,
) (commandPlan, error) {
	documents, budgetBytes, ok := lapsedReclaimBudget(m.options.RetryWindow)
	if !ok {
		return commandPlan{}, ErrInvalidOptions
	}
	type lapsed struct {
		digest [sha256.Size]byte
		epoch  uint64
	}
	var candidates [maxLapsedReclaimsPerOpen]lapsed
	count := 0
	err := snapshot.rangePrefixRaw(executionSessionLapsePrefix[:], func(key, value []byte) error {
		deadline, digest, epoch, err := openExecutionSessionLapseRow(key, value)
		if err != nil {
			return err
		}
		if clock.WallTime < deadline {
			return errStopLapseScan
		}
		if digest == exclude {
			return nil
		}
		candidates[count] = lapsed{digest: digest, epoch: epoch}
		count++
		if count == len(candidates) {
			return errStopLapseScan
		}
		return nil
	})
	if err != nil && !errors.Is(err, errStopLapseScan) {
		return commandPlan{}, err
	}
	for index := 0; index < count; index++ {
		session, present, readErr := sessionAt(snapshot, SessionStorageKey(candidates[index].digest), nil)
		if readErr != nil {
			return commandPlan{}, readErr
		}
		if !present {
			return commandPlan{}, fmt.Errorf("%w: lapse row without its session", ErrSessionCorrupt)
		}
		documents -= executionSessionReclaimDocuments(session.PhysicalSlotCount)
		budgetBytes -= int64(executionSessionReclaimBytes(session.PhysicalSlotCount))
		if documents < 0 || budgetBytes < 0 {
			break
		}
		var victim sessionReclaimVictim
		var found bool
		plan.systemRows, victim, found, err = planExecutionSessionReclaim(
			snapshot, candidates[index].digest, candidates[index].epoch, plan.systemRows, &plan.reclaimCounts,
		)
		if err != nil {
			return commandPlan{}, err
		}
		if !found {
			return commandPlan{}, fmt.Errorf("%w: lapse row without its session", ErrSessionCorrupt)
		}
		plan.reclaimVictims[plan.reclaimVictimCount] = victim
		plan.reclaimVictimCount++
	}
	return plan, nil
}

// earliestExecutionSessionLapse returns the earliest lapse deadline, if any
// execution session holds no pin.
func earliestExecutionSessionLapse(snapshot pointSnapshot) (int64, bool, error) {
	var deadline int64
	found := false
	err := snapshot.rangePrefixRaw(executionSessionLapsePrefix[:], func(key, value []byte) error {
		first, _, _, err := openExecutionSessionLapseRow(key, value)
		if err != nil {
			return err
		}
		deadline, found = first, true
		return errStopLapseScan
	})
	if err != nil && !errors.Is(err, errStopLapseScan) {
		return 0, false, err
	}
	return deadline, found, nil
}

// admitOpenAtCapacity decides whether a session Open that the session bound
// refuses at the planning clock is proposed anyway. Apply never proposes: it
// planned the reclaim on the entry's own clock, so its refusal is final. At
// admission, which plans on the last applied clock, the Open is proposed only
// when the earliest lapse deadline is not later than the leader's estimate of
// the clock the entry will apply at, which is a lower bound on that clock;
// the entry's own reclaim then frees at least one session. Otherwise it is
// refused before Raft and commits nothing.
func (m *Machine) admitOpenAtCapacity(snapshot pointSnapshot) (bool, error) {
	if !m.admitting || m.admissionClock.IsEmpty() {
		return false, nil
	}
	deadline, found, err := earliestExecutionSessionLapse(snapshot)
	if err != nil || !found {
		return false, err
	}
	return deadline <= m.admissionClock.WallTime, nil
}

// planExecutionPinHolder names the session that proposed an applied
// Acquire, Renew or Recover as the pin's holder, and reclaims the session the
// record named before when it is another one; a terminal transition names no
// holder and reclaims the last one. A terminal transition through the
// holder's own session instead returns that session to the non-holder state
// (leavesExecutionPin): it lapses on the clock again. Only an execution
// session can hold; a lease installed through any other class names no
// holder.
func planExecutionPinHolder(
	snapshot pointSnapshot,
	plan commandPlan,
	command replication.CommandView,
	current executionpin.Record,
	found bool,
	next *executionpin.Record,
) (commandPlan, error) {
	next.HolderSession, next.HolderEpoch = executionpin.Digest{}, 0
	if next.Status == executionpin.StatusActive &&
		command.AuthorityClass == replication.CommandAuthorityExecutionSession {
		next.HolderSession, next.HolderEpoch = executionpin.Digest(plan.sessionDigest), command.ClientEpoch
		plan.holdsExecutionPin = true
	}
	if found && current.HolderEpoch != 0 && next.HolderEpoch == 0 &&
		[sha256.Size]byte(current.HolderSession) == plan.sessionDigest &&
		current.HolderEpoch == command.ClientEpoch {
		plan.leavesExecutionPin = true
	}
	if !found || current.HolderEpoch == 0 ||
		current.HolderSession == next.HolderSession && current.HolderEpoch == next.HolderEpoch ||
		[sha256.Size]byte(current.HolderSession) == plan.sessionDigest {
		return plan, nil
	}
	var victim sessionReclaimVictim
	var reclaimed bool
	var err error
	plan.systemRows, victim, reclaimed, err = planExecutionSessionReclaim(
		snapshot, [sha256.Size]byte(current.HolderSession), current.HolderEpoch,
		plan.systemRows, &plan.reclaimCounts,
	)
	if err != nil || !reclaimed {
		return plan, err
	}
	plan.reclaimVictims[plan.reclaimVictimCount] = victim
	plan.reclaimVictimCount++
	return plan, nil
}

// appendReleasedPinHolderReclaim reclaims the session a released pin's lease
// was installed through, for an entry that has no session of its own: its
// fence accounting is complete on return.
func appendReleasedPinHolderReclaim(
	state State,
	snapshot pointSnapshot,
	holder executionpin.Digest,
	epoch uint64,
	rows []transactionRowMutation,
	counts *sessionReclaimCounts,
	fence *sessionFenceDelta,
) ([]transactionRowMutation, error) {
	if epoch == 0 {
		return rows, nil
	}
	var victim sessionReclaimVictim
	var found bool
	var err error
	rows, victim, found, err = planExecutionSessionReclaim(snapshot, [sha256.Size]byte(holder), epoch, rows, counts)
	if err != nil || !found {
		return rows, err
	}
	var account sessionFenceAccount
	if state.HistoricalFenceSlots != 0 || state.UnfencedSessionSlots != 0 {
		if err := account.removeSession(state, snapshot, victim); err != nil {
			return rows, err
		}
	}
	rows, err = account.appendRows(state, snapshot, rows)
	if err != nil {
		return rows, err
	}
	fence.historicalSlotsRemoved += account.delta.historicalSlotsRemoved
	fence.historicalRowsRemoved += account.delta.historicalRowsRemoved
	fence.unfencedRemoved += account.delta.unfencedRemoved
	return rows, nil
}
