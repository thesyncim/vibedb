package replicatedstate

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"math/rand"
	"testing"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
)

// requireHeldSessionsMatchPinRecords scans the system table and checks
// the two holder invariants reopen also checks: every held execution session
// is named (digest and epoch) by exactly one pin record, and a pin record
// whose holder session exists at the epoch it names names a held session.
func (r *executionSessionReclaim) requireHeldSessionsMatchPinRecords(where string) {
	r.t.Helper()
	type session struct {
		epoch uint64
		held  bool
	}
	sessions := map[[sha256.Size]byte]session{}
	holders := map[[sha256.Size]byte]map[uint64]int{}
	var records []executionpin.Record
	err := r.fixture.system.Table.RangeRawCurrent(func(key, value []byte) error {
		switch {
		case len(key) == 1+sha256.Size && key[0] == 1:
			view, err := OpenSessionRecord(value)
			if err != nil {
				return err
			}
			if view.AuthorityClass == replication.CommandAuthorityExecutionSession {
				sessions[view.Digest] = session{view.ClientEpoch, view.LeaseDeadlineUnixNano == executionSessionHeldDeadline}
			}
		case len(key) == executionPinRecordStorageKeyBytes && key[0] == executionPinRecordPrefix:
			record, err := executionpin.OpenRecord(value)
			if err != nil {
				return err
			}
			records = append(records, record)
		}
		return nil
	})
	if err != nil {
		r.t.Fatal(err)
	}
	for _, record := range records {
		if record.HolderEpoch == 0 {
			continue
		}
		digest := [sha256.Size]byte(record.HolderSession)
		if holders[digest] == nil {
			holders[digest] = map[uint64]int{}
		}
		holders[digest][record.HolderEpoch]++
		if s, ok := sessions[digest]; ok && s.epoch == record.HolderEpoch && !s.held {
			r.t.Fatalf("%s: pin %x names session %x epoch %d as holder, but its header is not held",
				where, record.PinID[:4], digest[:4], s.epoch)
		}
	}
	for digest, s := range sessions {
		if s.held && holders[digest][s.epoch] != 1 {
			r.t.Fatalf("%s: held session %x epoch %d is named by %d pin records",
				where, digest[:4], s.epoch, holders[digest][s.epoch])
		}
	}
}

// walkRequest is one request slot of the holder walk: its Create-time head,
// binding and pin, and, once its terminal-stage rows are written, the staged
// head and continuation a terminal entry starts from.
type walkRequest struct {
	head         requestledger.HeadRecord
	binding      executionpin.Binding
	pin          executionpin.PinID
	staged       bool
	stagedHead   requestledger.HeadRecord
	continuation requestledger.ContinuationRecord
}

// TestExecutionSessionHolderWalkKeepsHeldSessionsNamedByTheirPin drives
// random session Opens, Acquire, Renew and Recover through sessions,
// session-refused Release and Expire, retire and release, lapse reclaim and
// fused terminal entries that release a pin and reclaim its holder, then
// starts a fresh request in the ended one's place. After every entry each
// held execution session is named by exactly one pin record and no pin
// record names a session at its epoch that is not held; the completion of
// every pin command just applied is answerable; every few steps the machine
// reopens, which validates the same holder invariants.
func TestExecutionSessionHolderWalkKeepsHeldSessionsNamedByTheirPin(t *testing.T) {
	seeds, steps := 24, 160
	if testing.Short() {
		seeds, steps = 6, 80
	}
	events := map[string]int{}
	for seed := 0; seed < seeds; seed++ {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			rng := rand.New(rand.NewSource(int64(seed)*104729 + 7))
			r := newExecutionSessionReclaim(t)
			machine := r.fixture.machine
			clients := []replication.ID128{homeLedgerPinNode, id128(0x22), id128(0x33), id128(0x44), homeLedgerPinNode}
			wall := int64(1_000)
			created := 0
			newRequest := func() walkRequest {
				created++
				head, binding := homeLedgerRequestHead(t, r.fixture,
					requestledger.RequestID{byte(created), byte(created >> 8), 0x77}, byte(created))
				applyLedgerCreate(t, machine, r.fixture.binding, stampedMeta(r.index, absoluteStamp(wall, 0)), head)
				r.index++
				pin, err := executionpin.DerivePinID(binding)
				if err != nil {
					t.Fatal(err)
				}
				return walkRequest{head: head, binding: binding, pin: pin}
			}
			var requests [3]walkRequest
			for i := range requests {
				requests[i] = newRequest()
			}
			for step := 0; step < steps; step++ {
				switch rng.Intn(6) {
				case 0:
					wall += 1_000 + rng.Int63n(5_000_000_000)
				case 1:
					wall += int64(executionpin.MaxLeaseTermNanos)/2 + rng.Int63n(int64(executionpin.MaxLeaseTermNanos))
				case 2:
					wall += ExecutionSessionLapse + rng.Int63n(ExecutionSessionLapse)
				default:
					wall += 1 + rng.Int63n(2_000)
				}
				c := clients[rng.Intn(len(clients))]
				slot := rng.Intn(len(requests))
				request := &requests[slot]
				op := rng.Intn(13)
				where := fmt.Sprintf("seed %d step %d op %d", seed, step, op)
				switch op {
				case 0, 1:
					if _, found := r.session(c); !found {
						r.open(wall, c)
						events["open"]++
					}
				case 2, 3, 4, 5, 6:
					for _, candidate := range []executionpin.Operation{
						executionpin.OperationAcquire, executionpin.OperationRenew, executionpin.OperationRecover,
					}[rng.Intn(3):] {
						command, ok := r.lifecyclePinCommand(c, request.binding, request.pin, candidate, wall, rng)
						if !ok {
							continue
						}
						before, beforeFound, _ := machine.LookupExecutionPin(request.pin)
						r.apply(wall, command)
						after, afterFound, _ := machine.LookupExecutionPin(request.pin)
						if afterFound && (!beforeFound || after != before) {
							events[fmt.Sprintf("pin-mutated-op%d", candidate)]++
						}
						if _, err := machine.LookupCompletion(command); err != nil && err != ErrRetryRetired {
							t.Fatalf("%s: completion of an applied pin command: %v", where, err)
						}
						break
					}
				case 7:
					if r.lifecycleRetire(c, wall) {
						events["retire"]++
					}
				case 8:
					if r.lifecycleRelease(c, wall) {
						events["release"]++
					}
				case 9:
					// A pin session never ends its pin: Release and Expire
					// through it are refused.
					for _, o := range []executionpin.Operation{executionpin.OperationRelease, executionpin.OperationExpire} {
						command, ok := r.lifecyclePinCommand(c, request.binding, request.pin, o, wall, rng)
						if !ok {
							continue
						}
						before, beforeFound, _ := machine.LookupExecutionPin(request.pin)
						r.apply(wall, command)
						if after, afterFound, _ := machine.LookupExecutionPin(request.pin); afterFound != beforeFound || after != before {
							t.Fatalf("%s: a session's operation %d changed the pin", where, o)
						}
						events[fmt.Sprintf("refused-op%d", o)]++
					}
				case 10, 11, 12:
					// The fused terminal entry releases the pin it names and
					// reclaims the pin's holder session in the same entry.
					pin, found, err := machine.LookupExecutionPin(request.pin)
					if err != nil {
						t.Fatal(err)
					}
					if !found {
						continue
					}
					m := &homeLedgerMachine{t: t, fixture: r.fixture, next: r.index}
					if !request.staged {
						request.stagedHead, request.continuation = m.advanceToTerminalStage(request.head)
						request.staged = true
						r.index = m.next
					}
					script := newTerminalScript(t, m, request.stagedHead, request.continuation, pin, r.index)
					fused := homeLedgerOuterAt(t, machine.state.Binding, 1, homeLedgerPinNode, script.fused)
					r.apply(wall, fused)
					if completion := m.completion(fused); completion.ResultCode == ResultApplied {
						if _, still, _ := machine.LookupExecutionPin(request.pin); still {
							t.Fatalf("%s: an applied terminal left its pin", where)
						}
						events["terminal"]++
						*request = newRequest()
					} else {
						events["terminal-refused"]++
					}
				}
				r.requireHeldSessionsMatchPinRecords(where)
				if step%9 == 0 {
					r.reopen()
					machine = r.fixture.machine
				}
			}
			r.reopen()
		})
	}
	if events["terminal"] == 0 || events["pin-mutated-op1"] == 0 {
		t.Fatalf("the walk applied no terminal or no Acquire: %v", events)
	}
	t.Logf("events: %v", events)
}

// TestReopenRefusesAPinRecordThatNoLongerNamesItsHeldSession rewrites a
// held session's pin record (and its active-index digest, so every count and
// digest still agrees) to name another epoch of the session: the session is
// held, but no pin record names it at its epoch. Open refuses the image,
// which the unchanged image opens.
func TestReopenRefusesAPinRecordThatNoLongerNamesItsHeldSession(t *testing.T) {
	for _, corrupt := range []bool{false, true} {
		r := newExecutionSessionReclaim(t)
		binding, pin := r.lifecyclePin(1)
		client := id128(0x31)
		epoch := r.open(2_000, client)
		r.apply(3_000, executionSessionPinCommand(r.fixture.binding, client, epoch, 2, executionpin.Command{
			Operation: executionpin.OperationAcquire, Binding: binding, PinID: pin,
			AuthorityNode: executionpin.ID(client), AuthorityGeneration: 7,
			NextController: executionpin.ID(client), NextControllerEpoch: 1, NextLeaseExpiry: 90_000,
		}))
		record, found, err := r.fixture.machine.LookupExecutionPin(pin)
		if err != nil || !found || record.HolderEpoch != epoch {
			t.Fatalf("acquire through the session: found=%t holder epoch %d err=%v", found, record.HolderEpoch, err)
		}
		if corrupt {
			record.HolderEpoch++
			encoded, err := executionpin.AppendRecord(nil, record)
			if err != nil {
				t.Fatal(err)
			}
			recordKey, activeKey := executionPinRecordStorageKey(pin), executionPinActiveStorageKey(record)
			digest := sha256.Sum256(encoded)
			if _, err := r.fixture.system.Table.Put(recordKey[:], encoded); err != nil {
				t.Fatal(err)
			}
			if _, err := r.fixture.system.Table.Put(activeKey[:], digest[:]); err != nil {
				t.Fatal(err)
			}
		}
		_, err = Open(r.fixture.binding, r.fixture.bootstrap, r.fixture.system,
			UserTable{Name: "docs", Target: r.fixture.user}, r.fixture.log, r.fixture.machine.options)
		if corrupt && !errors.Is(err, ErrExecutionPinStateCorrupt) {
			t.Fatalf("a held session its pin record no longer names opened: %v", err)
		}
		if !corrupt && err != nil {
			t.Fatalf("the unchanged image: %v", err)
		}
	}
}

// TestReopenRefusesHeldSessionsAndPinRecordsThatDisagree checks the holder
// cross-check reopen and snapshot install run over the sessions and pin
// records their one scan collected: a held session no pin record names, a
// pin record naming a session at its epoch that is not held, and two pin
// records naming one held session are each refused; a lapsing session, a
// holder at another epoch and a sessionless pin are accepted.
func TestReopenRefusesHeldSessionsAndPinRecordsThatDisagree(t *testing.T) {
	heldDigest, lapsingDigest := [sha256.Size]byte{1}, [sha256.Size]byte{2}
	held := scannedSession{epoch: 7, authorityClass: replication.CommandAuthorityExecutionSession,
		leaseDeadline: executionSessionHeldDeadline}
	lapsing := scannedSession{epoch: 9, authorityClass: replication.CommandAuthorityExecutionSession,
		leaseDeadline: 1_000}
	pin := func(id byte, holder [sha256.Size]byte, epoch uint64) *scannedExecutionPin {
		return &scannedExecutionPin{record: executionpin.Record{PinID: executionpin.PinID{id},
			HolderSession: executionpin.Digest(holder), HolderEpoch: epoch}}
	}
	var sessions rsFlatTable[[sha256.Size]byte, scannedSession]
	sessions.set(heldDigest, held, rsSHA256Hash)
	sessions.set(lapsingDigest, lapsing, rsSHA256Hash)
	for name, tc := range map[string]struct {
		pins map[executionpin.PinID]*scannedExecutionPin
		ok   bool
	}{
		"named once": {map[executionpin.PinID]*scannedExecutionPin{
			{1}: pin(1, heldDigest, 7), {2}: pin(2, lapsingDigest, 8), {3}: pin(3, [sha256.Size]byte{}, 0),
		}, true},
		"held session without its pin": {map[executionpin.PinID]*scannedExecutionPin{
			{2}: pin(2, heldDigest, 6),
		}, false},
		"pin names a lapsing session at its epoch": {map[executionpin.PinID]*scannedExecutionPin{
			{1}: pin(1, heldDigest, 7), {2}: pin(2, lapsingDigest, 9),
		}, false},
		"two pins name one holder": {map[executionpin.PinID]*scannedExecutionPin{
			{1}: pin(1, heldDigest, 7), {2}: pin(2, heldDigest, 7),
		}, false},
	} {
		var pinTable rsFlatTable[executionpin.PinID, *scannedExecutionPin]
		for k, v := range tc.pins {
			pinTable.set(k, v, rsPinIDHash)
		}
		err := checkExecutionPinHolders(&sessions, &pinTable)
		if (err == nil) != tc.ok || (err != nil && !errors.Is(err, ErrExecutionPinStateCorrupt)) {
			t.Fatalf("%s: %v", name, err)
		}
	}
}
