package replicatedstate

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/store/durable"
)

// executionSessionPrototype is a pin session of the execution-session class,
// the only class a pin's holder session can have.
func executionSessionPrototype(binding Binding, client replication.ID128) replication.Command {
	prototype := executionPinSessionPrototype(binding, client)
	prototype.AuthorityClass = replication.CommandAuthorityExecutionSession
	return prototype
}

func executionSessionPinCommand(
	binding Binding,
	client replication.ID128,
	epoch, sequence uint64,
	nested executionpin.Command,
) []byte {
	raw, err := executionpin.AppendCommand(nil, nested)
	if err != nil {
		panic(err)
	}
	command := executionSessionPrototype(binding, client)
	command.Kind = replication.CommandExecutionPin
	command.ClientEpoch, command.ClientSequence, command.AckThrough = epoch, sequence, sequence-1
	command.Fingerprint = sha256.Sum256(append([]byte("execution-session-pin-test"), raw...))
	command.ExecutionPin = raw
	encoded, err := replication.AppendCommand(nil, command)
	if err != nil {
		panic(err)
	}
	return encoded
}

// executionSessionReclaim drives one machine through stamped entries.
type executionSessionReclaim struct {
	t       *testing.T
	fixture machineFixture
	index   uint64
}

func newExecutionSessionReclaim(t *testing.T) *executionSessionReclaim {
	t.Helper()
	fixture := newRequestLedgerMachineFixture(t, 1<<40)
	if _, err := fixture.machine.InstallSnapshot(fixture.bootstrap); err != nil {
		t.Fatal(err)
	}
	return &executionSessionReclaim{t: t, fixture: fixture, index: 2}
}

// seal creates binding's request, Sealed, at wall and returns the binding
// a session may acquire.
func (r *executionSessionReclaim) seal(wall int64, binding executionpin.Binding) executionpin.Binding {
	r.t.Helper()
	sealed := sealExecutionPinRequestAt(r.t, r.fixture.machine, r.fixture.binding,
		stampedMeta(r.index, absoluteStamp(wall, 0)), binding)
	r.index++
	return sealed
}

func (r *executionSessionReclaim) apply(wall int64, command []byte) {
	r.t.Helper()
	if _, err := r.fixture.machine.ApplyNormal(stampedMeta(r.index, absoluteStamp(wall, 0)), command); err != nil {
		r.t.Fatalf("apply at %d: %v", r.index, err)
	}
	r.index++
}

// open opens client's execution session at wall and returns its epoch.
func (r *executionSessionReclaim) open(wall int64, client replication.ID128) uint64 {
	r.t.Helper()
	encoded := encodeCommand(r.t, sessionOpenFor(executionSessionPrototype(r.fixture.binding, client)))
	epoch := r.index
	r.apply(wall, encoded)
	completion := r.completion(encoded)
	if completion.ResultCode != ResultSessionOpened || completion.ClientEpoch != epoch {
		r.t.Fatalf("open of %x = %+v", client, completion)
	}
	return epoch
}

func (r *executionSessionReclaim) completion(command []byte) replication.CompletionView {
	r.t.Helper()
	lookup, err := r.fixture.machine.LookupCompletion(command)
	if err != nil {
		r.t.Fatalf("lookup completion: %v", err)
	}
	completion, err := replication.OpenCompletion(lookup.Bytes)
	if err != nil {
		r.t.Fatal(err)
	}
	return completion
}

func (r *executionSessionReclaim) session(client replication.ID128) (SessionView, bool) {
	r.t.Helper()
	digest := SessionKey(replication.CommandAuthorityExecutionSession, []byte("pin-controller"), client)
	view, found, err := sessionAt(pointSnapshot{live: r.fixture.system.Collection}, SessionStorageKey(digest), nil)
	if err != nil {
		r.t.Fatal(err)
	}
	return view, found
}

// rowsFor counts the system rows a session owns: header, slots, binding and
// lapse row.
func (r *executionSessionReclaim) rowsFor(client replication.ID128) int {
	r.t.Helper()
	digest := SessionKey(replication.CommandAuthorityExecutionSession, []byte("pin-controller"), client)
	binding := AuthorityBindingStorageKey(sessionAuthorityIdentityKey(
		replication.CommandAuthorityExecutionSession, []byte("pin-controller"), client,
	))
	rows := 0
	err := r.fixture.system.Collection.RangeRawCurrent(func(key, value []byte) error {
		switch {
		case bytes.Equal(key, binding[:]),
			len(key) == 1+sha256.Size && key[0] == 1 && bytes.Equal(key[1:], digest[:]),
			len(key) == 1+sha256.Size+2 && key[0] == 2 && bytes.Equal(key[1:1+sha256.Size], digest[:]),
			isExecutionSessionLapseKey(key) && bytes.Equal(key[10:], digest[:]):
			rows++
		}
		return nil
	})
	if err != nil {
		r.t.Fatal(err)
	}
	return rows
}

// reopen opens a second machine over the same collections, which validates
// every session, slot, binding and lapse row against the state counters.
func (r *executionSessionReclaim) reopen() *Machine {
	r.t.Helper()
	reopened, err := Open(
		r.fixture.binding, r.fixture.bootstrap, r.fixture.system,
		UserCollection{Name: "docs", Target: r.fixture.user}, r.fixture.log, r.fixture.machine.options,
	)
	if err != nil {
		r.t.Fatalf("reopen: %v", err)
	}
	if !equalState(reopened.state, r.fixture.machine.state) {
		r.t.Fatalf("reopened state %+v, applied state %+v", reopened.state, r.fixture.machine.state)
	}
	return reopened
}

// TestExecutionPinTakeoverReclaimsTheHolderSessionAndRefusesItsReplay is the
// zombie gateway: a holder's session is reclaimed in the entry whose Recover
// fences it, and every later command of the reclaimed epoch, its exact last
// command included, is refused without changing the pin or the sessions,
// before and after its identity reopens a new epoch.
func TestExecutionPinTakeoverReclaimsTheHolderSessionAndRefusesItsReplay(t *testing.T) {
	r := newExecutionSessionReclaim(t)
	machine := r.fixture.machine
	holder, taker := id128(0xd0), id128(0xd8)
	binding := r.seal(900, executionPinTestBinding())
	pin, err := executionpin.DerivePinID(binding)
	if err != nil {
		t.Fatal(err)
	}
	holderEpoch := r.open(1_000, holder)
	if view, _ := r.session(holder); view.LeaseDeadlineUnixNano != 1_000+ExecutionSessionLapse ||
		r.rowsFor(holder) != 4 {
		t.Fatalf("opened session deadline %d rows %d", view.LeaseDeadlineUnixNano, r.rowsFor(holder))
	}
	acquire := executionpin.Command{
		Operation: executionpin.OperationAcquire, Binding: binding, PinID: pin,
		AuthorityNode: executionpin.ID(holder), AuthorityGeneration: 7,
		NextController: executionpin.ID(holder), NextControllerEpoch: 1, NextLeaseExpiry: 5_000,
	}
	acquireBytes := executionSessionPinCommand(r.fixture.binding, holder, holderEpoch, 2, acquire)
	r.apply(1_100, acquireBytes)
	record, _, err := machine.LookupExecutionPin(pin)
	holderDigest := SessionKey(replication.CommandAuthorityExecutionSession, []byte("pin-controller"), holder)
	if err != nil || record.HolderSession != executionpin.Digest(holderDigest) || record.HolderEpoch != holderEpoch {
		t.Fatalf("acquired record holder %x/%d, %v", record.HolderSession, record.HolderEpoch, err)
	}
	if view, _ := r.session(holder); view.LeaseDeadlineUnixNano != executionSessionHeldDeadline ||
		r.rowsFor(holder) != 4 {
		t.Fatalf("holder session deadline %d rows %d, want held and no lapse row",
			view.LeaseDeadlineUnixNano, r.rowsFor(holder))
	}

	takerEpoch := r.open(1_200, taker)
	acquireCertificate, _ := record.AcquireCertificate()
	acquireDigest, err := executionpin.AcquireCertificateDigest(acquireCertificate)
	if err != nil {
		t.Fatal(err)
	}
	recover := acquire
	recover.Operation = executionpin.OperationRecover
	recover.AuthorityNode = executionpin.ID(taker)
	recover.ExpectedController, recover.ExpectedControllerEpoch = executionpin.ID(holder), 1
	recover.ExpectedLeaseExpiry, recover.ExpectedLeaseRevision = 5_000, record.LeaseRevision
	recover.NextController, recover.NextControllerEpoch, recover.NextLeaseExpiry = executionpin.ID(taker), 2, 9_000
	recover.AcquireCertificateDigest = acquireDigest
	before := machine.state
	r.apply(5_000, executionSessionPinCommand(r.fixture.binding, taker, takerEpoch, 2, recover))
	if _, found := r.session(holder); found || r.rowsFor(holder) != 0 {
		t.Fatalf("takeover left the holder's session: found=%t rows=%d", found, r.rowsFor(holder))
	}
	if machine.state.SessionCount != before.SessionCount-1 ||
		machine.state.AuthorityBindingCount != before.AuthorityBindingCount-1 ||
		machine.state.SessionSlotCount != before.SessionSlotCount-2+1 {
		t.Fatalf("takeover counters %+v, before %+v", machine.state, before)
	}
	recovered, _, _ := machine.LookupExecutionPin(pin)
	takerDigest := SessionKey(replication.CommandAuthorityExecutionSession, []byte("pin-controller"), taker)
	if recovered.HolderSession != executionpin.Digest(takerDigest) || recovered.HolderEpoch != takerEpoch ||
		recovered.Controller != executionpin.ID(taker) {
		t.Fatalf("recovered record = %+v", recovered)
	}

	// The zombie holder returns: its exact last command and a new one are
	// both refused, at admission and at apply, and change nothing.
	renew := recover
	renew.Operation = executionpin.OperationRenew
	renew.AuthorityNode = executionpin.ID(holder)
	renew.NextController, renew.NextControllerEpoch, renew.NextLeaseExpiry = executionpin.ID(holder), 1, 9_500
	zombie := [][]byte{acquireBytes, executionSessionPinCommand(r.fixture.binding, holder, holderEpoch, 3, renew)}
	for _, command := range zombie {
		if err := machine.AdmitCommand(command); !errors.Is(err, ErrRetryRetired) {
			t.Fatalf("zombie admission = %v, want ErrRetryRetired", err)
		}
		state := machine.state
		r.apply(5_100, command)
		if _, err := machine.LookupCompletion(command); !errors.Is(err, ErrRetryRetired) {
			t.Fatalf("zombie completion lookup = %v, want ErrRetryRetired", err)
		}
		if got, _, _ := machine.LookupExecutionPin(pin); got != recovered ||
			machine.state.SessionCount != state.SessionCount || machine.state.SessionSlotCount != state.SessionSlotCount {
			t.Fatal("a zombie command changed the pin or the sessions")
		}
	}
	// Its identity opens a new epoch; the old epoch's bytes stay refused.
	reopenedEpoch := r.open(5_200, holder)
	if reopenedEpoch <= holderEpoch {
		t.Fatalf("reopened epoch %d, reclaimed %d", reopenedEpoch, holderEpoch)
	}
	for _, command := range zombie {
		if err := machine.AdmitCommand(command); !errors.Is(err, ErrRetryRetired) {
			t.Fatalf("zombie admission after reopen = %v, want ErrRetryRetired", err)
		}
	}
	if got, _, _ := machine.LookupExecutionPin(pin); got != recovered {
		t.Fatal("reopen changed the pin")
	}
	r.reopen()
}

// TestExecutionSessionThatNeverHeldAPinLapsesOnTheCommitClock opens sessions
// that never hold a pin, fills the bound with them, and shows that the bound
// refuses an Open until the replicated clock reaches their lapse deadline,
// after which an Open reclaims them by itself; the lapsed owner's next command
// is refused and it reopens at a new epoch. Every step reopens from disk.
func TestExecutionSessionThatNeverHeldAPinLapsesOnTheCommitClock(t *testing.T) {
	r := newExecutionSessionReclaim(t)
	machine := r.fixture.machine
	maxSessions := machine.options.MaxSessions
	const opened = int64(1_000)
	deadline := opened + ExecutionSessionLapse
	epochs := make([]uint64, maxSessions)
	for client := range maxSessions {
		epochs[client] = r.open(opened, id128(byte(client)))
	}
	if machine.state.SessionCount != maxSessions {
		t.Fatalf("filled %d sessions", machine.state.SessionCount)
	}
	r.reopen()
	late := id128(0xf0)
	lateOpen := encodeCommand(t, sessionOpenFor(executionSessionPrototype(r.fixture.binding, late)))
	// One nanosecond short of the deadline nothing has lapsed: the committed
	// Open is refused and changes no session.
	r.apply(deadline-1, lateOpen)
	if _, found := r.session(late); found || machine.state.SessionCount != maxSessions {
		t.Fatalf("Open before the lapse deadline: found=%t sessions=%d", found, machine.state.SessionCount)
	}
	// Its proposer learns that no session was opened, and may propose again.
	if _, err := machine.LookupCompletion(lateOpen); !errors.Is(err, ErrCompletionNotFound) {
		t.Fatalf("committed at-capacity Open lookup = %v, want ErrCompletionNotFound", err)
	}
	// Admission plans on the last applied clock, before the deadline. It
	// proposes the Open only when the leader's estimate of the clock the entry
	// applies at has reached the earliest lapse deadline.
	for _, estimate := range []hlc.Timestamp{{}, {WallTime: deadline - 1, Logical: 9}} {
		if err := machine.AdmitCommandAt(lateOpen, estimate); !errors.Is(err, ErrAdmissionBound) {
			t.Fatalf("admission at capacity with estimate %s = %v, want ErrAdmissionBound", estimate, err)
		}
	}
	if err := machine.AdmitCommandAt(lateOpen, hlc.Timestamp{WallTime: deadline}); err != nil {
		t.Fatalf("admission at capacity once the estimate reaches the deadline = %v", err)
	}
	r.apply(deadline, lateOpen)
	if _, found := r.session(late); !found ||
		machine.state.SessionCount != maxSessions-maxLapsedReclaimsPerOpen+1 {
		t.Fatalf("Open at the lapse deadline: found=%t sessions=%d", found, machine.state.SessionCount)
	}
	binding := executionPinTestBinding()
	pin, err := executionpin.DerivePinID(binding)
	if err != nil {
		t.Fatal(err)
	}
	reclaimed, owner := 0, -1
	for client := range maxSessions {
		if _, found := r.session(id128(byte(client))); !found {
			if r.rowsFor(id128(byte(client))) != 0 {
				t.Fatalf("lapsed session %d left rows", client)
			}
			reclaimed++
			owner = int(client)
			// The lapsed owner's next command is refused; nothing applies.
			pinCommand := executionSessionPinCommand(r.fixture.binding, id128(byte(client)), epochs[client], 2,
				executionpin.Command{
					Operation: executionpin.OperationAcquire, Binding: binding, PinID: pin,
					AuthorityNode: executionpin.ID(id128(byte(client))), AuthorityGeneration: 7,
					NextController: executionpin.ID(id128(byte(client))), NextControllerEpoch: 1,
					NextLeaseExpiry: uint64(deadline + 1_000),
				})
			if err := machine.AdmitCommand(pinCommand); !errors.Is(err, ErrRetryRetired) {
				t.Fatalf("lapsed session's command admission = %v, want ErrRetryRetired", err)
			}
		}
	}
	if reclaimed != maxLapsedReclaimsPerOpen {
		t.Fatalf("one Open reclaimed %d sessions", reclaimed)
	}
	r.reopen()
	// The lapsed owner reopens at a new epoch.
	if epoch := r.open(deadline+1, id128(byte(owner))); epoch <= epochs[owner] {
		t.Fatalf("reopened epoch %d", epoch)
	}
	r.reopen()
}

// TestExecutionSessionLapseRowsSurviveSnapshotInstall installs a snapshot
// artifact holding a lapsing session, a held session and a reclaimed one,
// and opens the staged candidate: the state row counts the lapse rows, so the
// system-row accounting of every chunk is exact, a persisted resume cursor
// included, and the candidate validates each lapse row against its header.
func TestExecutionSessionLapseRowsSurviveSnapshotInstall(t *testing.T) {
	r := newExecutionSessionReclaim(t)
	machine := r.fixture.machine
	lapsing, held := id128(0xa0), id128(0xb0)
	r.open(1_000, lapsing)
	heldEpoch := r.open(1_000, held)
	// Enough sessions that the system image spans several minimum chunks:
	// lapse rows sort before every session row, in the first chunk.
	const extra = 24
	for client := range extra {
		r.open(1_000, id128(byte(0x10+client)))
	}
	binding := r.seal(1_050, executionPinTestBinding())
	pin, err := executionpin.DerivePinID(binding)
	if err != nil {
		t.Fatal(err)
	}
	r.apply(1_100, executionSessionPinCommand(r.fixture.binding, held, heldEpoch, 2, executionpin.Command{
		Operation: executionpin.OperationAcquire, Binding: binding, PinID: pin,
		AuthorityNode: executionpin.ID(held), AuthorityGeneration: 7,
		NextController: executionpin.ID(held), NextControllerEpoch: 1, NextLeaseExpiry: 5_000,
	}))
	readSnapshot, err := machine.Snapshot("docs")
	if err != nil {
		t.Fatal(err)
	}
	var artifact bytes.Buffer
	manifest, err := WriteSnapshotArtifact(&artifact, readSnapshot, SnapshotArtifactOptions{
		TargetChunkBytes: MinSnapshotArtifactChunkBytes,
	})
	if closeErr := readSnapshot.Close(); err != nil || closeErr != nil {
		t.Fatalf("write artifact: %v %v", err, closeErr)
	}
	lapseRows, systemChunks := 0, 0
	if _, err := VerifySnapshotArtifact(bytes.NewReader(artifact.Bytes()), SnapshotArtifactCallbacks{
		BeginChunk: func(checkpoint SnapshotArtifactCheckpoint) error {
			if checkpoint.Collection == SnapshotArtifactSystem {
				systemChunks++
			}
			return nil
		},
		Row: func(collection SnapshotArtifactCollection, key, _ []byte) error {
			if collection == SnapshotArtifactSystem && isExecutionSessionLapseKey(key) {
				lapseRows++
			}
			return nil
		},
	}); err != nil || lapseRows != 1+extra || systemChunks < 2 {
		t.Fatalf("artifact lapse rows = %d over %d system chunks, %v", lapseRows, systemChunks, err)
	}
	// A transfer resumed after any verified chunk reaches the same artifact.
	var checkpoints []SnapshotArtifactCheckpoint
	if _, err := VerifySnapshotArtifact(bytes.NewReader(artifact.Bytes()), SnapshotArtifactCallbacks{
		Chunk: func(checkpoint SnapshotArtifactCheckpoint, _ *SnapshotArtifactCursor) error {
			checkpoints = append(checkpoints, checkpoint)
			return nil
		},
	}); err != nil {
		t.Fatal(err)
	}
	for _, split := range checkpoints {
		_, cursor, err := ContinueSnapshotArtifact(bytes.NewReader(artifact.Bytes()[:split.EndOffset]), nil, SnapshotArtifactCallbacks{})
		if !errors.Is(err, ErrSnapshotArtifact) || cursor == nil || cursor.Offset() != split.EndOffset {
			t.Fatalf("prefix through chunk %d: cursor=%v err=%v", split.Sequence, cursor, err)
		}
		// The cursor a receiver persists across a restart resumes exactly
		// as the in-memory one does.
		persisted, err := AppendSnapshotArtifactCursor(nil, cursor)
		if err != nil {
			t.Fatalf("encode cursor after chunk %d: %v", split.Sequence, err)
		}
		restored, err := OpenSnapshotArtifactCursor(persisted)
		if err != nil {
			t.Fatalf("decode cursor after chunk %d: %v", split.Sequence, err)
		}
		for _, from := range []*SnapshotArtifactCursor{cursor, restored} {
			resumed, _, err := ContinueSnapshotArtifact(bytes.NewReader(artifact.Bytes()[split.EndOffset:]), from, SnapshotArtifactCallbacks{})
			if err != nil || resumed.Digest != manifest.Digest {
				t.Fatalf("resume after chunk %d: %+v, %v", split.Sequence, resumed.Digest, err)
			}
		}
	}
	stageRoot := t.TempDir()
	system := systemTargetOf(createTargetAt(t, stageRoot, "ledger-system", durable.Options{
		OpaqueValues: true, MaxDocumentBytes: requestledger.MaxCommandBytes,
		MaxBatchDocuments: requestledger.MaxAckGCDeleteRows + 8,
		MaxBatchBytes:     128 << 20, ResidentBytes: 192 << 20,
	}).Collection)
	user := createTargetAt(t, stageRoot, "user", durable.Options{})
	stage, err := NewSnapshotArtifactStage(manifest, system, user, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stage.Receive(bytes.NewReader(artifact.Bytes()), func([]byte) error { return nil }); err != nil {
		t.Fatalf("receive artifact: %v", err)
	}
	stageLog, err := durable.NewTxnLog(stageRoot, durable.TxnLogOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stageLog.Close() })
	options := machineOptionsFor(user)
	options.TxnLimits.MaxDocuments = max(options.TxnLimits.MaxDocuments, machine.options.TxnLimits.MaxDocuments)
	options.MaxSessions, options.RetryWindow = machine.options.MaxSessions, machine.options.RetryWindow
	options.RequestLedgerCapacityBytes = machine.options.RequestLedgerCapacityBytes
	options.RequestLedgerCleanupReserveBytes = machine.options.RequestLedgerCleanupReserveBytes
	options.RequestLedgerRange = machine.options.RequestLedgerRange
	staged, err := stage.OpenCandidate(r.fixture.bootstrap, stageLog, options)
	if err != nil {
		t.Fatalf("open staged candidate: %v", err)
	}
	if staged.state.SessionCount != 2+extra || staged.state.SessionCount != machine.state.SessionCount ||
		staged.state.ExecutionSessionLapseCount != 1+extra ||
		staged.state.ExecutionSessionLapseCount != machine.state.ExecutionSessionLapseCount {
		t.Fatalf("staged sessions %d lapse rows %d, source %d and %d", staged.state.SessionCount,
			staged.state.ExecutionSessionLapseCount, machine.state.SessionCount, machine.state.ExecutionSessionLapseCount)
	}
	record, found, err := staged.LookupExecutionPin(pin)
	if err != nil || !found || record.HolderEpoch != heldEpoch {
		t.Fatalf("staged pin holder = %+v found=%t err=%v", record, found, err)
	}
}
