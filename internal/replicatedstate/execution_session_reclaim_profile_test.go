package replicatedstate

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/store/durable"
)

// newMinimumProfileExecutionSessionReclaim opens a ledger-home machine whose
// hidden collection has exactly RequiredSystemCollectionLimits, the tightest
// profile an owner may configure.
func newMinimumProfileExecutionSessionReclaim(t *testing.T) *executionSessionReclaim {
	t.Helper()
	dir := t.TempDir()
	required, ok := RequiredSystemCollectionLimits(constructionRetryWindow, true)
	if !ok {
		t.Fatal("invalid ledger profile")
	}
	system := systemTargetOf(createTargetAt(t, dir, "ledger-system", durable.Options{
		OpaqueValues: true, MaxKeyBytes: required.MaxKeyBytes, MaxDocumentBytes: required.MaxDocumentBytes,
		MaxBatchDocuments: required.MaxDistinctMutations, MaxBatchBytes: required.MaxBatchBytes,
	}).Collection)
	user := createTargetAt(t, dir, "user", durable.Options{})
	log, err := durable.NewTxnLog(dir, durable.TxnLogOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = log.Close() })
	binding, bootstrap := testBinding(), testBootstrap()
	options := machineOptionsFor(user)
	options.TxnLimits.MaxDocuments = max(options.TxnLimits.MaxDocuments, required.MaxDistinctMutations)
	options.RequestLedgerCapacityBytes, options.RequestLedgerCleanupReserveBytes = 1<<40, 1<<20
	options.RequestLedgerRange = RequestLedgerRange{Identity: requestledger.Digest{0x91}}
	machine, err := Open(binding, bootstrap, system, UserCollection{Name: "docs", Target: user}, log, options)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := machine.InstallSnapshot(bootstrap); err != nil {
		t.Fatal(err)
	}
	return &executionSessionReclaim{t: t, index: 2, fixture: machineFixture{
		machine: machine, binding: binding, bootstrap: bootstrap,
		system: system, user: user, log: log, dir: dir,
	}}
}

// fence moves the group to a new routing coordinate, so every retry slot
// written before it is referenced through a historical fence row.
func (r *executionSessionReclaim) fence(jump uint64) {
	r.t.Helper()
	applyAccountedTestFence(r.t, r.fixture.machine, jump, jump)
	r.index = r.fixture.machine.state.Applied + 1
}

// openAt opens client's execution session at the group's current fence.
func (r *executionSessionReclaim) openAt(wall int64, client replication.ID128) uint64 {
	r.t.Helper()
	encoded := encodeCommand(r.t, sessionOpenFor(executionSessionPrototype(r.fixture.machine.state.Binding, client)))
	epoch := r.index
	r.apply(wall, encoded)
	if completion := r.completion(encoded); completion.ResultCode != ResultSessionOpened || completion.ClientEpoch != epoch {
		r.t.Fatalf("open of %x = %+v", client, completion)
	}
	return epoch
}

// TestExecutionSessionReclaimFitsTheMinimumSystemProfile reclaims sessions
// whose retry ring is full and whose slots each reference a distinct
// historical fence, the largest reclaim there is, on a machine whose hidden
// collection has exactly the required limits: a takeover reclaims the
// previous holder in its own entry, and an Open reclaims lapsed sessions only
// as many as fit. Nothing is refused or poisoned, and every
// fence reference is accounted, as each reopen proves.
func TestExecutionSessionReclaimFitsTheMinimumSystemProfile(t *testing.T) {
	r := newMinimumProfileExecutionSessionReclaim(t)
	machine := r.fixture.machine
	window := machine.options.RetryWindow
	required, _ := RequiredSystemCollectionLimits(window, true)
	if machine.system.Limits.MaxDistinctMutations != required.MaxDistinctMutations ||
		machine.system.Limits.MaxBatchBytes != required.MaxBatchBytes {
		t.Fatalf("system limits %+v, required %+v", machine.system.Limits, required)
	}
	binding := r.seal(900, executionPinTestBinding())
	pin, err := executionpin.DerivePinID(binding)
	if err != nil {
		t.Fatal(err)
	}
	holder, taker := id128(0xd0), id128(0xd8)
	orphans := [...]replication.ID128{id128(0x10), id128(0x30)}
	wall := int64(1_000)
	holderEpoch := r.openAt(wall, holder)
	var orphanEpochs [len(orphans)]uint64
	for index, orphan := range orphans {
		orphanEpochs[index] = r.openAt(wall, orphan)
	}
	acquire := executionpin.Command{
		Operation: executionpin.OperationAcquire, Binding: binding, PinID: pin,
		AuthorityNode: executionpin.ID(holder), AuthorityGeneration: 7,
		NextController: executionpin.ID(holder), NextControllerEpoch: 1, NextLeaseExpiry: 50_000,
	}
	// Fill every ring, one slot per fence: the holder acquires and renews,
	// and each orphan's Acquire is refused because the pin exists.
	for sequence := uint64(2); sequence <= uint64(window); sequence++ {
		r.fence(sequence)
		wall += 1_000
		command := acquire
		if sequence > 2 {
			record, _, _ := machine.LookupExecutionPin(pin)
			acquireCertificate, _ := record.AcquireCertificate()
			command.Operation = executionpin.OperationRenew
			command.ExpectedController, command.ExpectedControllerEpoch = executionpin.ID(holder), 1
			command.ExpectedLeaseExpiry, command.ExpectedLeaseRevision = record.LeaseExpiry, record.LeaseRevision
			command.NextLeaseExpiry = record.LeaseExpiry + 1_000
			command.AcquireCertificateDigest, err = executionpin.AcquireCertificateDigest(acquireCertificate)
			if err != nil {
				t.Fatal(err)
			}
		}
		r.apply(wall, executionSessionPinCommand(machine.state.Binding, holder, holderEpoch, sequence, command))
		for index, orphan := range orphans {
			refused := acquire
			refused.AuthorityNode, refused.NextController = executionpin.ID(orphan), executionpin.ID(orphan)
			r.apply(wall, executionSessionPinCommand(machine.state.Binding, orphan, orphanEpochs[index], sequence, refused))
		}
	}
	for _, client := range []replication.ID128{holder, orphans[0], orphans[1]} {
		if view, _ := r.session(client); view.PhysicalSlotCount != window {
			t.Fatalf("session %x has %d slots, want a full ring of %d", client, view.PhysicalSlotCount, window)
		}
	}
	if record, _, _ := machine.LookupExecutionPin(pin); record.HolderEpoch != holderEpoch || record.LeaseRevision != uint64(window)-1 {
		t.Fatalf("holder record %+v", record)
	}

	// The takeover reclaims the holder's full ring in its own entry.
	r.fence(uint64(window) + 1)
	if machine.state.HistoricalFenceCount < uint64(window)-1 {
		t.Fatalf("%d historical fences, want one per coordinate", machine.state.HistoricalFenceCount)
	}
	takerEpoch := r.openAt(wall, taker)
	record, _, _ := machine.LookupExecutionPin(pin)
	acquireCertificate, _ := record.AcquireCertificate()
	acquireDigest, err := executionpin.AcquireCertificateDigest(acquireCertificate)
	if err != nil {
		t.Fatal(err)
	}
	recover := acquire
	recover.Operation = executionpin.OperationRecover
	recover.AuthorityNode, recover.NextController = executionpin.ID(taker), executionpin.ID(taker)
	recover.ExpectedController, recover.ExpectedControllerEpoch = executionpin.ID(holder), 1
	recover.ExpectedLeaseExpiry, recover.ExpectedLeaseRevision = record.LeaseExpiry, record.LeaseRevision
	recover.NextControllerEpoch, recover.NextLeaseExpiry = 2, record.LeaseExpiry+10_000
	recover.AcquireCertificateDigest = acquireDigest
	r.apply(int64(record.LeaseExpiry), executionSessionPinCommand(machine.state.Binding, taker, takerEpoch, 2, recover))
	if recovered, _, _ := machine.LookupExecutionPin(pin); recovered.Controller != executionpin.ID(taker) {
		t.Fatalf("takeover did not apply: %+v", recovered)
	}
	if _, found := r.session(holder); found {
		t.Fatal("takeover kept the holder's full session")
	}
	r.reopen()

	// Past the orphans' lapse deadline each Open reclaims as many full rings
	// as its budget holds: one here.
	lapsed := int64(record.LeaseExpiry) + ExecutionSessionLapse
	for step, client := range []replication.ID128{id128(0x50), id128(0x70)} {
		before := machine.state.SessionCount
		r.openAt(lapsed+int64(step), client)
		if machine.state.SessionCount != before {
			t.Fatalf("Open %d at the minimum profile: sessions %d -> %d, want one reclaimed",
				step, before, machine.state.SessionCount)
		}
		r.reopen()
	}
	for _, orphan := range orphans {
		if _, found := r.session(orphan); found {
			t.Fatalf("lapsed session %x was not reclaimed", orphan)
		}
	}
	if machine.state.HistoricalFenceCount != 0 || machine.state.HistoricalFenceSlots != 0 {
		t.Fatalf("historical fences left: %d rows, %d slots",
			machine.state.HistoricalFenceCount, machine.state.HistoricalFenceSlots)
	}
}
