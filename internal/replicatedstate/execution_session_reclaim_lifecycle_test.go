package replicatedstate

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/store/durable"
)

// TestWorstCaseTakeoverFitsTheMinimumProfileAtEveryWindow takes a pin over at
// the minimum profile, at several retry windows, in its largest shape: the
// taker's full ring has its opening slot on a historical fence (its Recover
// replaces a fenced slot), it holds for the first time (its lapse row goes),
// and the victim holder's full ring sits on distinct historical fences.
func TestWorstCaseTakeoverFitsTheMinimumProfileAtEveryWindow(t *testing.T) {
	for _, w := range []uint16{2, 3, 5, 8, 12, 16, 27, 40} {
		t.Run(fmt.Sprintf("w=%d", w), func(t *testing.T) { worstCaseTakeover(t, w) })
	}
}

func worstCaseTakeover(t *testing.T, w uint16) {
	r := newMinimumProfileExecutionSessionReclaimAt(t, w, true)
	machine := r.fixture.machine
	window := machine.options.RetryWindow
	binding := r.seal(900, executionPinTestBinding())
	pin, err := executionpin.DerivePinID(binding)
	if err != nil {
		t.Fatal(err)
	}
	holder, taker := id128(0xd0), id128(0xd8)
	wall := int64(1_000)
	holderEpoch := r.openAt(wall, holder)
	takerEpoch := r.openAt(wall, taker)
	acquire := executionpin.Command{
		Operation: executionpin.OperationAcquire, Binding: binding, PinID: pin,
		AuthorityNode: executionpin.ID(holder), AuthorityGeneration: 7,
		NextController: executionpin.ID(holder), NextControllerEpoch: 1, NextLeaseExpiry: 50_000,
	}
	for sequence := uint64(2); sequence <= uint64(window); sequence++ {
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
		refused := acquire
		refused.AuthorityNode, refused.NextController = executionpin.ID(taker), executionpin.ID(taker)
		r.apply(wall, executionSessionPinCommand(machine.state.Binding, taker, takerEpoch, sequence, refused))
	}
	for _, c := range []replication.ID128{holder, taker} {
		if view, _ := r.session(c); view.PhysicalSlotCount != window {
			t.Fatalf("session %x has %d slots", c, view.PhysicalSlotCount)
		}
	}
	r.fence(uint64(window) + 1)
	record, _, _ := machine.LookupExecutionPin(pin)
	cert, _ := record.AcquireCertificate()
	certDigest, _ := executionpin.AcquireCertificateDigest(cert)
	recoverCommand := acquire
	recoverCommand.Operation = executionpin.OperationRecover
	recoverCommand.AuthorityNode, recoverCommand.NextController = executionpin.ID(taker), executionpin.ID(taker)
	recoverCommand.ExpectedController, recoverCommand.ExpectedControllerEpoch = executionpin.ID(holder), 1
	recoverCommand.ExpectedLeaseExpiry, recoverCommand.ExpectedLeaseRevision = record.LeaseExpiry, record.LeaseRevision
	recoverCommand.NextControllerEpoch, recoverCommand.NextLeaseExpiry = 2, record.LeaseExpiry+10_000
	recoverCommand.AcquireCertificateDigest = certDigest
	before := machine.state
	r.apply(int64(record.LeaseExpiry), executionSessionPinCommand(machine.state.Binding, taker, takerEpoch, uint64(window)+1, recoverCommand))
	got, _, _ := machine.LookupExecutionPin(pin)
	_, holderFound := r.session(holder)
	if holderFound || got.Controller != executionpin.ID(taker) ||
		machine.state.SessionCount != before.SessionCount-1 ||
		machine.state.SessionSlotCount != before.SessionSlotCount-uint64(window) {
		t.Fatalf("takeover: controller %x holder found=%t sessions %d->%d slots %d->%d",
			got.Controller[:2], holderFound, before.SessionCount, machine.state.SessionCount,
			before.SessionSlotCount, machine.state.SessionSlotCount)
	}
	r.reopen()
}

// TestAppliedRecoverReplayAfterASecondTakeoverAppliesNothing applies a
// Recover C through S1 whose reply is lost; a second recovery reclaims S1.
// The zombie gateway replays C exactly, sends a new command on S1, then
// reopens its identity and replays C again: nothing applies.
func TestAppliedRecoverReplayAfterASecondTakeoverAppliesNothing(t *testing.T) {
	r := newExecutionSessionReclaim(t)
	machine := r.fixture.machine
	binding := r.seal(900, executionPinTestBinding())
	pin, err := executionpin.DerivePinID(binding)
	if err != nil {
		t.Fatal(err)
	}
	h, t1, t2 := id128(0xd0), id128(0xd8), id128(0xe0)
	he := r.open(1_000, h)
	e1 := r.open(1_000, t1)
	e2 := r.open(1_000, t2)
	acquire := executionpin.Command{
		Operation: executionpin.OperationAcquire, Binding: binding, PinID: pin,
		AuthorityNode: executionpin.ID(h), AuthorityGeneration: 7,
		NextController: executionpin.ID(h), NextControllerEpoch: 1, NextLeaseExpiry: 5_000,
	}
	r.apply(1_100, executionSessionPinCommand(r.fixture.binding, h, he, 2, acquire))
	recoverFrom := func(taker replication.ID128, epoch, seq uint64, prevController replication.ID128, prevEpoch uint64, wall int64, nextExpiry uint64) []byte {
		record, _, _ := machine.LookupExecutionPin(pin)
		cert, _ := record.AcquireCertificate()
		digest, _ := executionpin.AcquireCertificateDigest(cert)
		c := acquire
		c.Operation = executionpin.OperationRecover
		c.AuthorityNode, c.NextController = executionpin.ID(taker), executionpin.ID(taker)
		c.ExpectedController, c.ExpectedControllerEpoch = executionpin.ID(prevController), prevEpoch
		c.ExpectedLeaseExpiry, c.ExpectedLeaseRevision = record.LeaseExpiry, record.LeaseRevision
		c.NextControllerEpoch, c.NextLeaseExpiry = prevEpoch+1, nextExpiry
		c.AcquireCertificateDigest = digest
		return executionSessionPinCommand(r.fixture.binding, taker, epoch, seq, c)
	}
	c1 := recoverFrom(t1, e1, 2, h, 1, 5_000, 9_000)
	r.apply(5_000, c1)
	afterC1, _, _ := machine.LookupExecutionPin(pin)
	if afterC1.Controller != executionpin.ID(t1) {
		t.Fatal("first recover did not apply")
	}
	c2 := recoverFrom(t2, e2, 2, t1, 2, 9_000, 20_000)
	r.apply(9_000, c2)
	afterC2, _, _ := machine.LookupExecutionPin(pin)
	if afterC2.Controller != executionpin.ID(t2) {
		t.Fatal("second recover did not apply")
	}
	if _, found := r.session(t1); found {
		t.Fatal("T1's session was not reclaimed")
	}
	try := func(label string, command []byte) {
		err := machine.AdmitCommand(command)
		state := machine.state
		r.apply(9_100, command)
		got, _, _ := machine.LookupExecutionPin(pin)
		_, lookupErr := machine.LookupCompletion(command)
		same := got == afterC2 && machine.state.SessionCount == state.SessionCount
		if !same || !errors.Is(err, ErrRetryRetired) || !errors.Is(lookupErr, ErrRetryRetired) {
			t.Fatalf("%s: admission %v, lookup %v, unchanged %t", label, err, lookupErr, same)
		}
	}
	try("replay exact C1", c1)
	try("new command on S1", recoverFrom(t1, e1, 3, t2, 3, 9_000, 30_000))
	if reopened := r.open(9_200, t1); reopened <= e1 {
		t.Fatalf("T1 reopened at epoch %d, was %d", reopened, e1)
	}
	try("replay exact C1 after reopen", c1)
	r.reopen()
}

// TestCorruptLapseRowsAreRejectedAtOpen shows that a dropped, forged or
// mismatched lapse row cannot be opened; the same scan validates a staged
// snapshot candidate.
func TestCorruptLapseRowsAreRejectedAtOpen(t *testing.T) {
	type mutate func(r *executionSessionReclaim, key [executionSessionLapseKeyBytes]byte, digest [32]byte, deadline int64, epoch uint64) func()
	cases := []struct {
		name string
		do   func(t *testing.T, r *executionSessionReclaim, key [executionSessionLapseKeyBytes]byte, digest [32]byte, deadline int64, epoch uint64)
	}{
		{"drop lapse row", func(t *testing.T, r *executionSessionReclaim, key [executionSessionLapseKeyBytes]byte, _ [32]byte, _ int64, _ uint64) {
			if _, err := r.fixture.system.Collection.Delete(key[:]); err != nil {
				t.Fatal(err)
			}
		}},
		{"wrong epoch in lapse row", func(t *testing.T, r *executionSessionReclaim, key [executionSessionLapseKeyBytes]byte, _ [32]byte, _ int64, epoch uint64) {
			if _, err := r.fixture.system.Collection.Put(key[:], appendExecutionSessionLapseValue(epoch+1)); err != nil {
				t.Fatal(err)
			}
		}},
		{"extra lapse row for unknown session", func(t *testing.T, r *executionSessionReclaim, _ [executionSessionLapseKeyBytes]byte, _ [32]byte, deadline int64, epoch uint64) {
			forged := executionSessionLapseKey(deadline+1, [32]byte{9, 9, 9})
			if _, err := r.fixture.system.Collection.Put(forged[:], appendExecutionSessionLapseValue(epoch)); err != nil {
				t.Fatal(err)
			}
		}},
		{"lapse row at a different deadline than its header", func(t *testing.T, r *executionSessionReclaim, key [executionSessionLapseKeyBytes]byte, digest [32]byte, deadline int64, epoch uint64) {
			if _, err := r.fixture.system.Collection.Delete(key[:]); err != nil {
				t.Fatal(err)
			}
			moved := executionSessionLapseKey(deadline-5, digest)
			if _, err := r.fixture.system.Collection.Put(moved[:], appendExecutionSessionLapseValue(epoch)); err != nil {
				t.Fatal(err)
			}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := newExecutionSessionReclaim(t)
			client := id128(0x10)
			epoch := r.open(1_000, client)
			digest := SessionKey(replication.CommandAuthorityExecutionSession, []byte("pin-controller"), client)
			deadline := int64(1_000) + ExecutionSessionLapse
			key := executionSessionLapseKey(deadline, digest)
			tc.do(t, r, key, digest, deadline, epoch)
			_, err := Open(r.fixture.binding, r.fixture.bootstrap, r.fixture.system,
				UserCollection{Name: "docs", Target: r.fixture.user}, r.fixture.log, r.fixture.machine.options)
			if err == nil {
				t.Fatalf("%s: corrupt lapse state opened", tc.name)
			}
		})
	}
}

func systemRowImage(t *testing.T, m machineFixture) map[string]string {
	t.Helper()
	rows := make(map[string]string)
	if err := m.system.Collection.RangeRawCurrent(func(key, value []byte) error {
		rows[string(key)] = string(value)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return rows
}

// TestLapseReclaimBatchLaneMatchesSingletonApply applies the same entry stream,
// four execution-session Opens then two Opens past their lapse deadline (each
// reclaims two), once entry-by-entry and once through the leader's batch lane,
// and compares the published state and every system row.
func TestLapseReclaimBatchLaneMatchesSingletonApply(t *testing.T) {
	single := newNormalBatchFixture(t, 8, 8)
	batched := newNormalBatchFixture(t, 8, 8)
	for _, f := range []normalBatchFixture{single, batched} {
		if _, err := f.machine.InstallSnapshot(f.bootstrap); err != nil {
			t.Fatal(err)
		}
	}
	type step struct {
		wall   int64
		client replication.ID128
	}
	steps := []step{{1_000, id128(0x10)}, {1_000, id128(0x20)}, {1_000, id128(0x30)}, {1_000, id128(0x40)},
		{1_000 + ExecutionSessionLapse + 1, id128(0x50)}, {1_000 + ExecutionSessionLapse + 2, id128(0x60)}}
	var entries []raftmodel.NormalApply
	for i, s := range steps {
		command := encodeCommand(t, sessionOpenFor(executionSessionPrototype(single.binding, s.client)))
		entries = append(entries, raftmodel.NormalApply{Meta: stampedMeta(uint64(2+i), absoluteStamp(s.wall, 0)), Data: command})
	}
	for _, e := range entries {
		if _, err := single.machine.ApplyNormal(e.Meta, e.Data); err != nil {
			t.Fatalf("singleton apply %d: %v", e.Meta.Index, err)
		}
	}
	for done := 0; done < len(entries); {
		rest := entries[done:]
		n, _, err := batched.machine.ApplyNormalBatch(rest, make([][32]byte, len(rest)))
		if err != nil {
			t.Fatalf("batch at %d: %v", done, err)
		}
		if n == 0 {
			// fall back to a singleton step exactly as the driver does
			if _, err := batched.machine.ApplyNormal(rest[0].Meta, rest[0].Data); err != nil {
				t.Fatal(err)
			}
			n = 1
		}
		done += n
	}
	if !equalState(single.machine.state, batched.machine.state) {
		t.Fatalf("states differ:\nsingle  %+v\nbatched %+v", single.machine.state, batched.machine.state)
	}
	a, b := systemRowImage(t, single.machineFixture), systemRowImage(t, batched.machineFixture)
	if len(a) != len(b) {
		t.Fatalf("row counts differ %d vs %d", len(a), len(b))
	}
	for k, v := range a {
		if b[k] != v {
			t.Fatalf("row %x differs", k)
		}
	}
}

// newMinimumProfileBatchFixture is newNormalBatchFixture with the hidden collection
// at exactly RequiredSystemCollectionLimits of a ledger-home group, the only
// group a pin can be held on, on the checkpoint-group lane.
func newMinimumProfileBatchFixture(t *testing.T) normalBatchFixture {
	t.Helper()
	dir := t.TempDir()
	open := func(name string, options durable.Options) CollectionTarget {
		file, err := os.OpenFile(filepath.Join(dir, name+".vdb"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = file.Close() })
		collection, err := durable.Create(file, options)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = collection.Close() })
		return targetOf(collection)
	}
	required, ok := RequiredSystemCollectionLimits(constructionRetryWindow, true)
	if !ok {
		t.Fatal("invalid ledger profile")
	}
	systemOptions := durable.Options{OpaqueValues: true, MaxKeyBytes: required.MaxKeyBytes,
		MaxDocumentBytes: required.MaxDocumentBytes, MaxBatchDocuments: required.MaxDistinctMutations,
		MaxBatchBytes: required.MaxBatchBytes}
	system := systemTargetOf(open("system", systemOptions).Collection)
	userOptions := durable.Options{}
	user := open("user", userOptions)
	log, err := durable.NewTxnLog(dir, durable.TxnLogOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = log.Close() })
	group, err := durable.NewCheckpointGroup(log, []durable.NamedCollection{
		{Name: systemCollectionName, Collection: system.Collection},
		{Name: "docs", Collection: user.Collection},
	}, durable.CheckpointGroupOptions{CheckpointEvery: 1024})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = group.Close() })
	binding, bootstrap := testBinding(), testBootstrap()
	options := machineOptionsFor(user)
	options.TxnLimits.MaxDocuments = max(options.TxnLimits.MaxDocuments, required.MaxDistinctMutations)
	options.CheckpointGroup = group
	options.RequestLedgerCapacityBytes, options.RequestLedgerCleanupReserveBytes = 1<<40, 1<<20
	options.RequestLedgerRange = RequestLedgerRange{Identity: requestledger.Digest{0x91}}
	machine, err := Open(binding, bootstrap, system, UserCollection{Name: "docs", Target: user}, log, options)
	if err != nil {
		t.Fatal(err)
	}
	return normalBatchFixture{
		machineFixture: machineFixture{machine: machine, binding: binding, bootstrap: bootstrap, system: system, user: user, log: log, dir: dir},
		group:          group, systemOptions: systemOptions, userOptions: userOptions, machineOptions: options,
	}
}

// newMinimumProfileExecutionSessionReclaimAt is newMinimumProfileExecutionSessionReclaim at an
// arbitrary retry window, with the hidden collection at exactly
// RequiredSystemCollectionLimits and the transaction limits at exactly the
// required floor plus one reserved capture row (not configured here).
func newMinimumProfileExecutionSessionReclaimAt(t *testing.T, w uint16, ledger bool) *executionSessionReclaim {
	t.Helper()
	dir := t.TempDir()
	required, ok := RequiredSystemCollectionLimits(w, ledger)
	if !ok {
		t.Fatal("window")
	}
	options := durable.Options{OpaqueValues: true, MaxKeyBytes: required.MaxKeyBytes,
		MaxDocumentBytes: required.MaxDocumentBytes, MaxBatchDocuments: required.MaxDistinctMutations,
		MaxBatchBytes: required.MaxBatchBytes}
	if ledger {
		// The ledger profile's batches outgrow the default resident bound.
		options.ResidentBytes = 192 << 20
	}
	system := systemTargetOf(createProfileTarget(t, dir, "system", options).Collection)
	user := createTargetAt(t, dir, "user", durable.Options{})
	log, err := durable.NewTxnLog(dir, durable.TxnLogOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = log.Close() })
	binding, bootstrap := testBinding(), testBootstrap()
	opts := machineOptionsFor(user)
	opts.RetryWindow = w
	docs, err := RequiredBundleTransactionDocuments(user.Limits.MaxDistinctMutations, w, false)
	if err != nil {
		t.Fatal(err)
	}
	opts.TxnLimits.MaxDocuments = max(docs, required.MaxDistinctMutations)
	if ledger {
		opts.RequestLedgerCapacityBytes, opts.RequestLedgerCleanupReserveBytes = 1<<40, 1<<20
		opts.RequestLedgerRange = RequestLedgerRange{Identity: requestledger.Digest{0x91}}
	}
	machine, err := Open(binding, bootstrap, system, UserCollection{Name: "docs", Target: user}, log, opts)
	if err != nil {
		t.Fatalf("open at w=%d: %v", w, err)
	}
	if _, err := machine.InstallSnapshot(bootstrap); err != nil {
		t.Fatal(err)
	}
	return &executionSessionReclaim{t: t, index: 2, fixture: machineFixture{
		machine: machine, binding: binding, bootstrap: bootstrap, system: system, user: user, log: log, dir: dir,
	}}
}

func createProfileTarget(t *testing.T, dir, name string, options durable.Options) CollectionTarget {
	t.Helper()
	file, err := os.OpenFile(filepath.Join(dir, name+".vdb"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = file.Close() })
	collection, err := durable.Create(file, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = collection.Close() })
	return targetOf(collection)
}

// TestLapseOpenAtTheMinimumProfileAtEveryWindow opens, past their deadline,
// sessions that reclaim two full-ring orphans on distinct historical fences,
// at exactly the required limits for each window. Each Open reclaims at least
// one, and nothing is refused or poisoned.
func TestLapseOpenAtTheMinimumProfileAtEveryWindow(t *testing.T) {
	for _, w := range []uint16{2, 3, 5, 8, 12, 16, 27, 40} {
		t.Run(fmt.Sprintf("w=%d", w), func(t *testing.T) {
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
			for step, c := range []replication.ID128{id128(0x50), id128(0x70)} {
				before := machine.state.SessionCount
				r.openAt(lapsed+int64(step), c)
				if machine.state.SessionCount > before {
					t.Fatalf("Open %d: sessions %d -> %d, want at least one reclaimed", step, before, machine.state.SessionCount)
				}
				r.reopen()
			}
			for _, o := range orphans {
				if _, found := r.session(o); found {
					t.Fatalf("lapsed orphan %x survived two Opens", o)
				}
			}
		})
	}
}

// TestBatchedLapseReclaimThenTheVictimsCommandMatchesSingletonApply applies
// an Open that lapse-reclaims X through the batch lane, then X's own pin
// command, and the same entries one by one: both reach the same state and
// rows, X's command creates no pin, and nothing is poisoned.
func TestBatchedLapseReclaimThenTheVictimsCommandMatchesSingletonApply(t *testing.T) {
	single := newNormalBatchFixture(t, 8, 8)
	batched := newNormalBatchFixture(t, 8, 8)
	x, y := id128(0x10), id128(0x20)
	binding := executionPinTestBinding()
	pin, err := executionpin.DerivePinID(binding)
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range []normalBatchFixture{single, batched} {
		if _, err := f.machine.InstallSnapshot(f.bootstrap); err != nil {
			t.Fatal(err)
		}
		if _, err := f.machine.ApplyNormal(stampedMeta(2, absoluteStamp(1_000, 0)),
			encodeCommand(t, sessionOpenFor(executionSessionPrototype(f.binding, x)))); err != nil {
			t.Fatal(err)
		}
	}
	xEpoch := uint64(2)
	acquire := executionpin.Command{
		Operation: executionpin.OperationAcquire, Binding: binding, PinID: pin,
		AuthorityNode: executionpin.ID(x), AuthorityGeneration: 7,
		NextController: executionpin.ID(x), NextControllerEpoch: 1, NextLeaseExpiry: uint64(2_000 + ExecutionSessionLapse),
	}
	lapsed := int64(1_000) + ExecutionSessionLapse + 1
	entries := []raftmodel.NormalApply{
		{Meta: stampedMeta(3, absoluteStamp(lapsed, 0)), Data: encodeCommand(t, sessionOpenFor(executionSessionPrototype(single.binding, y)))},
	}
	pinCommand := executionSessionPinCommand(single.binding, x, xEpoch, 2, acquire)
	for _, f := range []normalBatchFixture{single} {
		for _, e := range entries {
			if _, err := f.machine.ApplyNormal(e.Meta, e.Data); err != nil {
				t.Fatal(err)
			}
		}
		// X's pin command is a CommandExecutionPin: the batch lane never takes
		// it, so it is applied singly on both machines; the shape under test is
		// the Open's reclaim inside a batch followed by a singleton command.
		if _, err := f.machine.ApplyNormal(stampedMeta(4, absoluteStamp(lapsed+1, 0)), pinCommand); err != nil {
			t.Fatalf("singleton apply of zombie command: %v", err)
		}
	}
	n, _, err := batched.machine.ApplyNormalBatch(entries, make([][32]byte, 1))
	if err != nil || n != 1 {
		t.Fatalf("batch open: n=%d err=%v", n, err)
	}
	if _, err := batched.machine.ApplyNormal(stampedMeta(4, absoluteStamp(lapsed+1, 0)), pinCommand); err != nil {
		t.Fatalf("zombie command after batched reclaim: %v", err)
	}
	if !equalState(single.machine.state, batched.machine.state) {
		t.Fatal("batched and singleton states differ")
	}
	a, b := systemRowImage(t, single.machineFixture), systemRowImage(t, batched.machineFixture)
	if len(a) != len(b) {
		t.Fatalf("row counts %d vs %d", len(a), len(b))
	}
	for k, v := range a {
		if b[k] != v {
			t.Fatalf("row %x differs", k)
		}
	}
	if got, found, _ := batched.machine.LookupExecutionPin(pin); found {
		t.Fatalf("zombie command created a pin: %+v", got)
	}
}

func minimumProfileFullRingSetup(t *testing.T, f normalBatchFixture) []raftmodel.NormalApply {
	t.Helper()
	machine := f.machine
	if _, err := machine.InstallSnapshot(f.bootstrap); err != nil {
		t.Fatal(err)
	}
	r := &executionSessionReclaim{t: t, index: 2, fixture: f.machineFixture}
	window := machine.options.RetryWindow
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
		NextController: executionpin.ID(holder), NextControllerEpoch: 1, NextLeaseExpiry: 50_000,
	}
	for sequence := uint64(2); sequence <= uint64(window); sequence++ {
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
	r.fence(uint64(window) + 1)
	lapsed := int64(1_000) + ExecutionSessionLapse + 1_000_000
	var entries []raftmodel.NormalApply
	for i, c := range []replication.ID128{id128(0x50), id128(0x70), id128(0x90)} {
		command := encodeCommand(t, sessionOpenFor(executionSessionPrototype(machine.state.Binding, c)))
		entries = append(entries, raftmodel.NormalApply{
			Meta: stampedMeta(machine.state.Applied+1+uint64(i), absoluteStamp(lapsed+int64(i), 0)), Data: command,
		})
	}
	return entries
}

// TestMinimumProfileBatchLaneMatchesSingletonApply runs two twins at exactly
// the required limits: one applies three lapse-reclaiming Opens entry by
// entry, the other through the batch lane with the driver's singleton
// fallback when the lane defers an entry. Their states and rows match.
func TestMinimumProfileBatchLaneMatchesSingletonApply(t *testing.T) {
	single, batched := newMinimumProfileBatchFixture(t), newMinimumProfileBatchFixture(t)
	singleEntries := minimumProfileFullRingSetup(t, single)
	batchedEntries := minimumProfileFullRingSetup(t, batched)
	for _, e := range singleEntries {
		if _, err := single.machine.ApplyNormal(e.Meta, e.Data); err != nil {
			t.Fatalf("singleton apply %d: %v", e.Meta.Index, err)
		}
	}
	for done := 0; done < len(batchedEntries); {
		rest := batchedEntries[done:]
		n, _, err := batched.machine.ApplyNormalBatch(rest, make([][32]byte, len(rest)))
		if err != nil {
			t.Fatalf("batch lane at %d: %v", done, err)
		}
		if n == 0 {
			if _, err := batched.machine.ApplyNormal(rest[0].Meta, rest[0].Data); err != nil {
				t.Fatalf("fallback singleton at %d: %v", done, err)
			}
			n = 1
		}
		done += n
	}
	if !equalState(single.machine.state, batched.machine.state) {
		t.Fatalf("states differ:\nsingle  %+v\nbatched %+v", single.machine.state, batched.machine.state)
	}
	a, b := systemRowImage(t, single.machineFixture), systemRowImage(t, batched.machineFixture)
	if len(a) != len(b) {
		t.Fatalf("row counts %d vs %d", len(a), len(b))
	}
	for k, v := range a {
		if b[k] != v {
			t.Fatalf("row %x differs", k)
		}
	}
}

// TestTakeoverAfterTheHolderSessionIsGoneOrReopenedReclaimsNothing takes over
// a pin whose record names (H, E1) after H's gateway retired and released
// that session ("gone"), or released it and reopened at a newer epoch
// ("newer epoch"). The takeover reclaims nothing and leaves every counter and
// the reopened session intact.
func TestTakeoverAfterTheHolderSessionIsGoneOrReopenedReclaimsNothing(t *testing.T) {
	for _, reopenHolder := range []bool{false, true} {
		name := map[bool]string{false: "gone", true: "newer epoch"}[reopenHolder]
		t.Run(name, func(t *testing.T) {
			r := newExecutionSessionReclaim(t)
			machine := r.fixture.machine
			binding := r.seal(900, executionPinTestBinding())
			pin, err := executionpin.DerivePinID(binding)
			if err != nil {
				t.Fatal(err)
			}
			h, taker := id128(0xd0), id128(0xd8)
			e1 := r.open(1_000, h)
			et := r.open(1_000, taker)
			acquire := executionpin.Command{
				Operation: executionpin.OperationAcquire, Binding: binding, PinID: pin,
				AuthorityNode: executionpin.ID(h), AuthorityGeneration: 7,
				NextController: executionpin.ID(h), NextControllerEpoch: 1, NextLeaseExpiry: 5_000,
			}
			r.apply(1_100, executionSessionPinCommand(r.fixture.binding, h, e1, 2, acquire))
			// H's gateway retires and releases its session itself.
			base := executionSessionPrototype(r.fixture.binding, h)
			base.ClientEpoch, base.ClientSequence = e1, 3
			base.Fingerprint = sha256.Sum256([]byte("retire-holder"))
			retire := sessionRetirement(base)
			r.apply(1_200, encodeCommand(t, retire))
			r.apply(1_300, encodeCommand(t, sessionRelease(retire)))
			if _, found := r.session(h); found {
				t.Fatal("holder session still present after Retire+Release")
			}
			record, _, _ := machine.LookupExecutionPin(pin)
			if record.HolderEpoch != e1 {
				t.Fatalf("record no longer names the holder: %+v", record)
			}
			var e3 uint64
			if reopenHolder {
				e3 = r.open(1_400, h)
			}
			before := machine.state
			cert, _ := record.AcquireCertificate()
			digest, _ := executionpin.AcquireCertificateDigest(cert)
			recoverCommand := acquire
			recoverCommand.Operation = executionpin.OperationRecover
			recoverCommand.AuthorityNode, recoverCommand.NextController = executionpin.ID(taker), executionpin.ID(taker)
			recoverCommand.ExpectedController, recoverCommand.ExpectedControllerEpoch = executionpin.ID(h), 1
			recoverCommand.ExpectedLeaseExpiry, recoverCommand.ExpectedLeaseRevision = record.LeaseExpiry, record.LeaseRevision
			recoverCommand.NextControllerEpoch, recoverCommand.NextLeaseExpiry = 2, 9_000
			recoverCommand.AcquireCertificateDigest = digest
			r.apply(5_000, executionSessionPinCommand(r.fixture.binding, taker, et, 2, recoverCommand))
			after, _, _ := machine.LookupExecutionPin(pin)
			if after.Controller != executionpin.ID(taker) || after.HolderEpoch != et {
				t.Fatalf("takeover did not apply: %+v", after)
			}
			if machine.state.SessionCount != before.SessionCount ||
				machine.state.AuthorityBindingCount != before.AuthorityBindingCount ||
				machine.state.SessionSlotCount != before.SessionSlotCount+1 {
				t.Fatalf("counters moved: before %+v after %+v", before, machine.state)
			}
			view, found := r.session(h)
			if reopenHolder && (!found || view.ClientEpoch != e3) {
				t.Fatalf("reopened holder identity was disturbed: found=%t %+v (want epoch %d)", found, view, e3)
			}
			if !reopenHolder && found {
				t.Fatal("holder session reappeared")
			}
			r.reopen()
		})
	}
}
