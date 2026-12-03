package replicatedstate

// Property tests of the execution-session lifecycle: lapse counting under a
// random walk with reopens, resume cursors at every chunk boundary, the
// lapse-reclaim budget at every retry window and the worst-case reclaims.

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"math/rand"
	"testing"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/replication"
)

// ---- helpers --------------------------------------------------------------

// lifecycleSeal seals request n's pin binding on machine at index, at wall
// 500+index, and returns the binding: a pin is acquired only for a Sealed
// request.
func lifecycleSeal(t *testing.T, machine *Machine, fixture Binding, index uint64, n byte) executionpin.Binding {
	t.Helper()
	binding := executionPinTestBinding()
	binding.RequestKey = testExecutionPinRequestKey(n)
	return sealExecutionPinRequestAt(t, machine, fixture, stampedMeta(index, absoluteStamp(500+int64(index), 0)), binding)
}

// lifecyclePin seals request n at the driver's next index and returns its
// binding and pin.
func (r *executionSessionReclaim) lifecyclePin(n byte) (executionpin.Binding, executionpin.PinID) {
	binding := lifecycleSeal(r.t, r.fixture.machine, r.fixture.binding, r.index, n)
	r.index++
	pin, err := executionpin.DerivePinID(binding)
	if err != nil {
		r.t.Fatal(err)
	}
	return binding, pin
}

// lifecycleCensus scans the system collection and returns the lapse rows, the
// lapsing headers and the live headers.
type lifecycleCensus struct {
	lapseRows    map[[sha256.Size]byte]uint64 // digest -> deadline
	lapseEpochs  map[[sha256.Size]byte]uint64
	lapsingHdrs  map[[sha256.Size]byte]uint64 // digest -> deadline
	heldHdrs     int
	execSessions int
}

func (r *executionSessionReclaim) lifecycleCensus() lifecycleCensus {
	r.t.Helper()
	c := lifecycleCensus{
		lapseRows: map[[sha256.Size]byte]uint64{}, lapseEpochs: map[[sha256.Size]byte]uint64{},
		lapsingHdrs: map[[sha256.Size]byte]uint64{},
	}
	err := r.fixture.system.Collection.RangeRawCurrent(func(key, value []byte) error {
		switch {
		case isExecutionSessionLapseKey(key):
			deadline, digest, epoch, err := openExecutionSessionLapseRow(key, value)
			if err != nil {
				return err
			}
			c.lapseRows[digest] = uint64(deadline)
			c.lapseEpochs[digest] = epoch
		case len(key) == 1+sha256.Size && key[0] == 1:
			view, err := OpenSessionRecord(value)
			if err != nil {
				return err
			}
			if view.AuthorityClass == replication.CommandAuthorityExecutionSession {
				c.execSessions++
				if executionSessionLapses(view.AuthorityClass, view.LeaseDeadlineUnixNano) {
					c.lapsingHdrs[view.Digest] = uint64(view.LeaseDeadlineUnixNano)
				} else {
					c.heldHdrs++
				}
			}
		}
		return nil
	})
	if err != nil {
		r.t.Fatal(err)
	}
	return c
}

// lifecycleInvariant: counter == lapse rows == lapsing headers, exact digest sets.
func (r *executionSessionReclaim) lifecycleInvariant(where string) {
	r.t.Helper()
	c := r.lifecycleCensus()
	count := r.fixture.machine.state.ExecutionSessionLapseCount
	if uint64(len(c.lapseRows)) != count || uint64(len(c.lapsingHdrs)) != count {
		r.t.Fatalf("%s: counter %d, lapse rows %d, lapsing headers %d", where, count, len(c.lapseRows), len(c.lapsingHdrs))
	}
	for digest, deadline := range c.lapsingHdrs {
		if got, ok := c.lapseRows[digest]; !ok || got != deadline {
			r.t.Fatalf("%s: header %x deadline %d has lapse row %d (%t)", where, digest[:4], deadline, got, ok)
		}
	}
}

func lifecycleFingerprint(label string, epoch uint64) [32]byte {
	return sha256.Sum256([]byte(fmt.Sprintf("lifecycle/%s/%d", label, epoch)))
}

// lifecyclePinCommand builds a valid pin command of op for the pin's current record
// through client c's session and returns the encoded outer command.
func (r *executionSessionReclaim) lifecyclePinCommand(
	c replication.ID128, binding executionpin.Binding, pin executionpin.PinID,
	op executionpin.Operation, wall int64, rng *rand.Rand,
) ([]byte, bool) {
	view, found := r.session(c)
	if !found || view.Status != SessionActive {
		return nil, false
	}
	record, pinFound, err := r.fixture.machine.LookupExecutionPin(pin)
	if err != nil {
		r.t.Fatal(err)
	}
	next := uint64(wall) + 1 + uint64(rng.Int63n(int64(executionpin.MaxLeaseTermNanos)-1))
	base := executionpin.Command{
		Operation: op, Binding: binding, PinID: pin,
		AuthorityNode: executionpin.ID(c), AuthorityGeneration: 7,
	}
	if !pinFound {
		if op != executionpin.OperationAcquire {
			return nil, false
		}
		base.NextController, base.NextControllerEpoch, base.NextLeaseExpiry = executionpin.ID(c), 1, next
		return executionSessionPinCommand(r.fixture.binding, c, view.ClientEpoch, view.HighSequence+1, base), true
	}
	if op == executionpin.OperationAcquire {
		base.NextController, base.NextControllerEpoch, base.NextLeaseExpiry = executionpin.ID(c), 1, next
		return executionSessionPinCommand(r.fixture.binding, c, view.ClientEpoch, view.HighSequence+1, base), true
	}
	cert, ok := record.AcquireCertificate()
	if !ok {
		return nil, false
	}
	certDigest, err := executionpin.AcquireCertificateDigest(cert)
	if err != nil {
		r.t.Fatal(err)
	}
	base.ExpectedController, base.ExpectedControllerEpoch = record.Controller, record.ControllerEpoch
	base.ExpectedLeaseExpiry, base.ExpectedLeaseRevision = record.LeaseExpiry, record.LeaseRevision
	switch op {
	case executionpin.OperationRenew:
		base.NextController, base.NextControllerEpoch, base.NextLeaseExpiry = record.Controller, record.ControllerEpoch, next
		base.AcquireCertificateDigest = certDigest
	case executionpin.OperationRecover:
		base.NextController, base.NextControllerEpoch, base.NextLeaseExpiry = executionpin.ID(c), record.ControllerEpoch+1, next
		base.AcquireCertificateDigest = certDigest
	case executionpin.OperationRelease:
		base.PrepareTerminalDigest = executionpin.Digest{1}
		base.AcquireCertificateDigest = certDigest
	case executionpin.OperationExpire:
	default:
		return nil, false
	}
	return executionSessionPinCommand(r.fixture.binding, c, view.ClientEpoch, view.HighSequence+1, base), true
}

func (r *executionSessionReclaim) lifecycleRetire(c replication.ID128, wall int64) bool {
	view, found := r.session(c)
	if !found || view.Status != SessionActive {
		return false
	}
	base := executionSessionPrototype(r.fixture.binding, c)
	base.ClientEpoch, base.ClientSequence = view.ClientEpoch, view.HighSequence+1
	base.Fingerprint = lifecycleFingerprint("retire", view.ClientEpoch)
	r.apply(wall, encodeCommand(r.t, sessionRetirement(base)))
	return true
}

func (r *executionSessionReclaim) lifecycleRelease(c replication.ID128, wall int64) bool {
	view, found := r.session(c)
	if !found || view.Status != SessionRetired {
		return false
	}
	base := executionSessionPrototype(r.fixture.binding, c)
	base.ClientEpoch, base.ClientSequence = view.ClientEpoch, view.HighSequence
	base.Fingerprint = lifecycleFingerprint("retire", view.ClientEpoch)
	r.apply(wall, encodeCommand(r.t, sessionRelease(sessionRetirement(base))))
	return true
}

// ---- 1. B1: counter vs rows across every path (randomized) ----------------

// TestExecutionSessionLapseCounterRandomWalkAcrossReopen drives opens, first holds, renews, takeovers,
// terminals through the holder (F7), retire+release of lapsing and holding
// sessions and lapse reclaim, and after every entry requires counter ==
// lapse rows == lapsing headers; every few steps it reopens (full validator).
// It also checks that a lapse reclaim never deletes a session that an active
// pin still names with a live lease.
var lifecycleEvents = map[string]int{}

func TestExecutionSessionLapseCounterRandomWalkAcrossReopen(t *testing.T) {
	seeds := 24
	steps := 140
	if testing.Short() {
		seeds, steps = 4, 60
	}
	for seed := 0; seed < seeds; seed++ {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			rng := rand.New(rand.NewSource(int64(seed)*7919 + 13))
			r := newExecutionSessionReclaim(t)
			machine := r.fixture.machine
			clients := []replication.ID128{id128(0x11), id128(0x22), id128(0x33), id128(0x44), id128(0x55), id128(0x66)}
			var bindings [3]executionpin.Binding
			var pins [3]executionpin.PinID
			for i := range pins {
				bindings[i], pins[i] = r.lifecyclePin(byte(i + 1))
			}
			wall := int64(1_000)
			ops := map[string]int{}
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
				pi := rng.Intn(len(pins))
				op := rng.Intn(10)
				where := fmt.Sprintf("seed %d step %d op %d", seed, step, op)
				scBefore, lcBefore := machine.state.SessionCount, machine.state.ExecutionSessionLapseCount
				switch op {
				case 0, 1: // open
					if _, found := r.session(c); !found {
						// Lapse reclaim: remember victims' pin links.
						before := r.lifecycleCensus()
						pinHolders := map[[sha256.Size]byte]uint64{} // digest -> max live lease expiry of pins naming it
						for i := range pins {
							rec, ok, _ := machine.LookupExecutionPin(pins[i])
							if ok && rec.Status == executionpin.StatusActive && rec.HolderEpoch != 0 {
								key := [sha256.Size]byte(rec.HolderSession)
								if rec.LeaseExpiry > pinHolders[key] {
									pinHolders[key] = rec.LeaseExpiry
								}
							}
						}
						r.open(wall, c)
						after := r.lifecycleCensus()
						// any lapsing session deleted by this Open that an active pin still named
						for digest, deadline := range before.lapsingHdrs {
							if _, still := after.lapsingHdrs[digest]; still {
								continue
							}
							if int64(deadline) > wall {
								t.Fatalf("%s: lapse row %x with deadline %d (> clock %d) vanished in an Open", where, digest[:4], deadline, wall)
							}
							if expiry, named := pinHolders[digest]; named && expiry > uint64(wall) {
								t.Fatalf("%s: lapse reclaim deleted session %x still named holder of a pin with live lease (expiry %d > clock %d)",
									where, digest[:4], expiry, wall)
							}
						}
						ops["open"]++
					}
				case 2, 3, 4: // acquire / renew / recover through c
					for _, candidate := range []executionpin.Operation{
						executionpin.OperationAcquire, executionpin.OperationRenew, executionpin.OperationRecover,
					}[rng.Intn(3):] {
						if cmd, ok := r.lifecyclePinCommand(c, bindings[pi], pins[pi], candidate, wall, rng); ok {
							r.apply(wall, cmd)
							ops[fmt.Sprintf("pin%d", candidate)]++
							break
						}
					}
				case 5, 6: // terminal through c
					op := executionpin.OperationRelease
					if rng.Intn(2) == 0 {
						op = executionpin.OperationExpire
					}
					if cmd, ok := r.lifecyclePinCommand(c, bindings[pi], pins[pi], op, wall, rng); ok {
						r.apply(wall, cmd)
						ops[fmt.Sprintf("pin%d", op)]++
					}
				case 7: // retire
					if r.lifecycleRetire(c, wall) {
						ops["retire"]++
					}
				case 8, 9: // release
					if r.lifecycleRelease(c, wall) {
						ops["release"]++
					}
				}
				scAfter, lcAfter := machine.state.SessionCount, machine.state.ExecutionSessionLapseCount
				switch {
				case op <= 1 && scAfter < scBefore+1 && scBefore > 0:
					lifecycleEvents["open_with_lapse_reclaim"]++
				case op >= 2 && op <= 4 && lcAfter+1 == lcBefore && scAfter == scBefore:
					lifecycleEvents["first_hold(lapse row dropped)"]++
				case op >= 2 && op <= 6 && scAfter < scBefore:
					lifecycleEvents["pin_entry_reclaimed_a_session(takeover)"]++
				case op >= 5 && op <= 6 && lcAfter != lcBefore:
					lifecycleEvents["pin_session_terminal_moved_lapse_rows"]++
				case op >= 8 && lcAfter+1 == lcBefore && scAfter+1 == scBefore:
					lifecycleEvents["release_of_lapsing_session"]++
				case op >= 8 && lcAfter == lcBefore && scAfter+1 == scBefore:
					lifecycleEvents["release_of_holder_session"]++
				}
				r.lifecycleInvariant(where)
				if step%9 == 0 {
					r.reopen()
				}
			}
			r.reopen()
		})
	}
	// The walk must reach every lapse-row transition, and a pin session's
	// Release or Expire, refused, must never move a lapse row.
	for _, event := range []string{
		"open_with_lapse_reclaim", "first_hold(lapse row dropped)",
		"pin_entry_reclaimed_a_session(takeover)", "release_of_lapsing_session",
	} {
		if lifecycleEvents[event] == 0 {
			t.Errorf("the walk never reached %s: %v", event, lifecycleEvents)
		}
	}
	if lifecycleEvents["pin_session_terminal_moved_lapse_rows"] != 0 {
		t.Errorf("a pin-session terminal moved a lapse row: %v", lifecycleEvents)
	}
}

// ---- 1b. B1: persisted cursor at every chunk boundary ---------------------

type lifecycleBoundary struct{ prev, next string }

func lifecycleKind(key []byte) string {
	switch {
	case bytes.Equal(key, stateKey):
		return "state"
	case isExecutionSessionLapseKey(key):
		return "lapse"
	case len(key) == 18 && bytes.Equal(key[:2], sessionFencePrefix[:]):
		return "fence"
	case len(key) == 1+sha256.Size && key[0] == 1:
		return "session"
	case len(key) == 1+sha256.Size+2 && key[0] == 2:
		return "slot"
	case len(key) == 1+sha256.Size && key[0] == 3:
		return "binding"
	}
	return "other"
}

func TestSnapshotCursorResumesAtEveryChunkWithLapseRowsAcrossChunks(t *testing.T) {
	r := newExecutionSessionReclaim(t)
	machine := r.fixture.machine
	seen := map[lifecycleBoundary]int{}
	maxN := 120
	if testing.Short() {
		maxN = 70
	}
	for n := 1; n <= maxN; n++ {
		r.open(1_000+int64(n), id128(byte(n)))
		if n < 20 && n%3 != 0 {
			continue
		}
		readSnapshot, err := machine.Snapshot("docs")
		if err != nil {
			t.Fatal(err)
		}
		var artifact bytes.Buffer
		manifest, err := WriteSnapshotArtifact(&artifact, readSnapshot, SnapshotArtifactOptions{TargetChunkBytes: MinSnapshotArtifactChunkBytes})
		if closeErr := readSnapshot.Close(); err != nil || closeErr != nil {
			t.Fatalf("write artifact: %v %v", err, closeErr)
		}
		var checkpoints []SnapshotArtifactCheckpoint
		var lastKey []byte
		pending := false
		var prevKind string
		if _, err := VerifySnapshotArtifact(bytes.NewReader(artifact.Bytes()), SnapshotArtifactCallbacks{
			BeginChunk: func(cp SnapshotArtifactCheckpoint) error {
				if cp.Collection == SnapshotArtifactSystem && lastKey != nil {
					pending, prevKind = true, lifecycleKind(lastKey)
				}
				return nil
			},
			Row: func(collection SnapshotArtifactCollection, key, _ []byte) error {
				if collection != SnapshotArtifactSystem {
					return nil
				}
				if pending {
					seen[lifecycleBoundary{prevKind, lifecycleKind(key)}]++
					pending = false
				}
				lastKey = append(lastKey[:0], key...)
				return nil
			},
			Chunk: func(cp SnapshotArtifactCheckpoint, _ *SnapshotArtifactCursor) error {
				checkpoints = append(checkpoints, cp)
				return nil
			},
		}); err != nil {
			t.Fatalf("n=%d verify: %v", n, err)
		}
		for _, split := range checkpoints {
			_, cursor, err := ContinueSnapshotArtifact(bytes.NewReader(artifact.Bytes()[:split.EndOffset]), nil, SnapshotArtifactCallbacks{})
			if !errors.Is(err, ErrSnapshotArtifact) || cursor == nil || cursor.Offset() != split.EndOffset {
				t.Fatalf("n=%d prefix %d: cursor=%v err=%v", n, split.Sequence, cursor, err)
			}
			persisted, err := AppendSnapshotArtifactCursor(nil, cursor)
			if err != nil {
				t.Fatalf("n=%d encode cursor after chunk %d: %v", n, split.Sequence, err)
			}
			restored, err := OpenSnapshotArtifactCursor(persisted)
			if err != nil {
				t.Fatalf("n=%d decode cursor after chunk %d: %v", n, split.Sequence, err)
			}
			for _, from := range []*SnapshotArtifactCursor{cursor, restored} {
				resumed, _, err := ContinueSnapshotArtifact(bytes.NewReader(artifact.Bytes()[split.EndOffset:]), from, SnapshotArtifactCallbacks{})
				if err != nil || resumed.Digest != manifest.Digest {
					t.Fatalf("n=%d resume after chunk %d: %v", n, split.Sequence, err)
				}
			}
		}
	}
	if seen[lifecycleBoundary{"lapse", "lapse"}] == 0 || seen[lifecycleBoundary{"lapse", "session"}] == 0 {
		t.Fatalf("test did not exercise a cursor inside the lapse rows or between the last lapse row and the first session row: %v", seen)
	}
}

// ---- 4. F7 / one pin per session ------------------------------------------

func TestLapseReclaimBudgetHoldsOneFullRingAtEveryRetryWindow(t *testing.T) {
	for w := uint16(1); w <= MaxSessionRetryWindow; w++ {
		docs, budgetBytes, ok := lapsedReclaimBudget(w)
		profile, pok := RequiredSystemCollectionLimits(w, false)
		ledger, lok := RequiredSystemCollectionLimits(w, true)
		if !ok || !pok || !lok {
			t.Fatalf("w=%d not ok", w)
		}
		fullDocs, fullBytes := executionSessionReclaimDocuments(w), int64(executionSessionReclaimBytes(w))
		if docs < fullDocs || budgetBytes < fullBytes {
			t.Fatalf("w=%d: budget (%d docs, %d bytes) below one full-ring session (%d, %d)", w, docs, budgetBytes, fullDocs, fullBytes)
		}
		// Largest set of full-ring sessions that fits, capped at 2: its total must
		// fit the minimum profile and the ledger profile.
		maxVictims := 0
		d, b := docs, budgetBytes
		for k := 0; k < maxLapsedReclaimsPerOpen; k++ {
			d -= fullDocs
			b -= fullBytes
			if d < 0 || b < 0 {
				break
			}
			maxVictims++
		}
		totalDocs := sessionOpenBaseDocuments + maxVictims*fullDocs
		totalBytes := int64(sessionOpenBaseBytes()) + int64(maxVictims)*fullBytes
		if totalDocs > profile.MaxDistinctMutations || totalBytes > int64(profile.MaxBatchBytes) ||
			totalDocs > ledger.MaxDistinctMutations || totalBytes > int64(ledger.MaxBatchBytes) {
			t.Fatalf("w=%d: %d victims need (%d docs, %d bytes), profile (%d, %d)", w, maxVictims, totalDocs, totalBytes,
				profile.MaxDistinctMutations, profile.MaxBatchBytes)
		}
		if w <= 3 || w == MaxSessionRetryWindow {
			t.Logf("w=%d budget=(%d docs, %d bytes) full-ring=(%d, %d) fullring victims=%d profile=(%d docs, %d bytes)",
				w, docs, budgetBytes, fullDocs, fullBytes, maxVictims, profile.MaxDistinctMutations, profile.MaxBatchBytes)
		}
	}
}

func TestWorstCaseReclaimsFitAtExtremeRetryWindows(t *testing.T) {
	for _, w := range []uint16{1, 2, 3, 256} {
		t.Run(fmt.Sprintf("takeover_w=%d", w), func(t *testing.T) {
			if w == 1 {
				t.Skip("takeover scenario needs sequence 2..w; covered by the Open case below")
			}
			worstCaseTakeover(t, w)
		})
		t.Run(fmt.Sprintf("lapse_open_w=%d", w), func(t *testing.T) { lifecycleLapseOpenAt(t, w) })
	}
}

func lifecycleLapseOpenAt(t *testing.T, w uint16) {
	r := newMinimumProfileExecutionSessionReclaimAt(t, w, true)
	machine := r.fixture.machine
	binding := r.seal(900, executionPinTestBinding())
	pin, err := executionpin.DerivePinID(binding)
	if err != nil {
		t.Fatal(err)
	}
	holder := id128(0xd0)
	orphans := [...]replication.ID128{id128(0x10), id128(0x30)}
	wall := int64(1_000)
	holderEpoch := r.openAt(wall, holder)
	var orphanEpochs [len(orphans)]uint64
	for i, o := range orphans {
		orphanEpochs[i] = r.openAt(wall, o)
	}
	acquire := executionpin.Command{
		Operation: executionpin.OperationAcquire, Binding: binding, PinID: pin,
		AuthorityNode: executionpin.ID(holder), AuthorityGeneration: 7,
		NextController: executionpin.ID(holder), NextControllerEpoch: 1, NextLeaseExpiry: 5_000_000,
	}
	for sequence := uint64(2); sequence <= uint64(w); sequence++ {
		r.fence(sequence)
		wall += 1_000
		command := acquire
		if sequence > 2 {
			record, _, _ := machine.LookupExecutionPin(pin)
			cert, _ := record.AcquireCertificate()
			command.Operation = executionpin.OperationRenew
			command.ExpectedController, command.ExpectedControllerEpoch = executionpin.ID(holder), 1
			command.ExpectedLeaseExpiry, command.ExpectedLeaseRevision = record.LeaseExpiry, record.LeaseRevision
			command.NextLeaseExpiry = record.LeaseExpiry + 1_000
			command.AcquireCertificateDigest, err = executionpin.AcquireCertificateDigest(cert)
			if err != nil {
				t.Fatal(err)
			}
		}
		r.apply(wall, executionSessionPinCommand(machine.state.Binding, holder, holderEpoch, sequence, command))
		for i, o := range orphans {
			refused := acquire
			refused.AuthorityNode, refused.NextController = executionpin.ID(o), executionpin.ID(o)
			r.apply(wall, executionSessionPinCommand(machine.state.Binding, o, orphanEpochs[i], sequence, refused))
		}
	}
	r.fence(uint64(w) + 1)
	lapsed := int64(1_000) + ExecutionSessionLapse + 1_000_000
	// At w=1 the holder never acquires (no sequence 2..w), so it lapses too:
	// three lapsed sessions, otherwise the two orphans. Each Open reclaims at
	// least one at the minimum budget.
	opens := []replication.ID128{id128(0x50), id128(0x70), id128(0x90)}
	if w > 1 {
		opens = opens[:len(orphans)]
	}
	for step, c := range opens {
		before := machine.state.SessionCount
		r.openAt(lapsed+int64(step), c)
		if machine.state.SessionCount > before {
			t.Fatalf("Open %d: sessions %d -> %d, want at least one reclaimed", step, before, machine.state.SessionCount)
		}
		r.reopen()
	}
	for _, o := range orphans {
		if _, found := r.session(o); found {
			t.Fatalf("lapsed orphan %x survived three Opens", o)
		}
	}
}

// ---- 6. F4: concurrent admitted Opens at capacity --------------------------
