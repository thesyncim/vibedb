package replicatedstate

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/store/durable"
)

// newMinimumProfileHomeLedgerMachine opens a request-ledger machine whose
// hidden collection has exactly RequiredSystemCollectionLimits for its retry
// window with the request ledger, the tightest profile an owner may
// configure.
func newMinimumProfileHomeLedgerMachine(t *testing.T) *homeLedgerMachine {
	t.Helper()
	const retryWindow = uint16(8)
	required, ok := RequiredSystemCollectionLimits(retryWindow, true)
	if !ok {
		t.Fatal("no required system profile")
	}
	dir := t.TempDir()
	openCollection := func(name string, options durable.Options) *durable.Collection {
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
		return collection
	}
	system := systemTargetOf(openCollection("system", durable.Options{
		OpaqueValues: true, MaxKeyBytes: required.MaxKeyBytes, MaxDocumentBytes: required.MaxDocumentBytes,
		MaxBatchDocuments: required.MaxDistinctMutations,
		MaxBatchBytes:     required.MaxBatchBytes, ResidentBytes: 192 << 20,
	}))
	if system.Limits.MaxDistinctMutations != required.MaxDistinctMutations ||
		system.Limits.MaxBatchBytes != required.MaxBatchBytes {
		t.Fatalf("system limits %+v, required %+v", system.Limits, required)
	}
	user := targetOf(openCollection("user", durable.Options{}))
	log, err := durable.NewTxnLog(dir, durable.TxnLogOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = log.Close() })
	binding, bootstrap := testBinding(), testBootstrap()
	machine, err := Open(binding, bootstrap, system, UserCollection{Name: "docs", Target: user}, log, Options{
		TxnLimits: durable.TxnLimits{
			MaxCollections: 2,
			MaxDocuments:   max(user.Limits.MaxDistinctMutations+4, system.Limits.MaxDistinctMutations),
			MaxBytes:       1 << 30,
		},
		MaxSessions: 128, RetryWindow: retryWindow,
		RequestLedgerCapacityBytes: 64 << 20, RequestLedgerCleanupReserveBytes: 1 << 20,
		RequestLedgerRange: RequestLedgerRange{Identity: requestledger.Digest{0x91}},
	})
	if err != nil {
		t.Fatalf("Open minimum-profile ledger: %v", err)
	}
	if _, err := machine.InstallSnapshot(bootstrap); err != nil {
		t.Fatal(err)
	}
	return &homeLedgerMachine{t: t, next: 2, fixture: machineFixture{
		machine: machine, binding: binding, bootstrap: bootstrap,
		system: system, user: user, log: log, dir: dir,
	}}
}

// TestFusedTerminalReclaimFitsTheMinimumLedgerProfile releases, with the
// fused PrepareReleaseComplete, a pin whose holder session has a full retry
// ring whose slots each reference a distinct historical fence: the largest
// holder reclaim there is. On a hidden collection sized exactly to
// RequiredSystemCollectionLimits the one entry applies, deletes the session
// whole and leaves no fence reference.
func TestFusedTerminalReclaimFitsTheMinimumLedgerProfile(t *testing.T) {
	m := newMinimumProfileHomeLedgerMachine(t)
	machine := m.fixture.machine
	window := machine.options.RetryWindow
	head, binding := homeLedgerHead(t, m.fixture, 0x64)
	_, _, epoch := applySessionOpen(t, machine, 2, executionSessionPrototype(m.fixture.binding, homeLedgerPinNode))
	applyLedgerCreate(t, machine, m.fixture.binding, normalMeta(3), head)
	m.next = 4
	acquire, _ := homeLedgerAcquire(t, binding, 1_000)
	m.applyAt(m.next, raftmodel.EntryStamp{}, executionSessionPinCommand(machine.state.Binding, homeLedgerPinNode, epoch, 2, acquire))
	for sequence := uint64(3); sequence <= uint64(window); sequence++ {
		applyAccountedTestFence(t, machine, sequence, sequence)
		m.next = machine.state.Applied + 1
		record, found, err := machine.LookupExecutionPin(acquire.PinID)
		if err != nil || !found {
			t.Fatal("pin", err)
		}
		certificate, _ := record.AcquireCertificate()
		certificateDigest, err := executionpin.AcquireCertificateDigest(certificate)
		if err != nil {
			t.Fatal(err)
		}
		renew := acquire
		renew.Operation = executionpin.OperationRenew
		renew.ExpectedController, renew.ExpectedControllerEpoch = record.Controller, record.ControllerEpoch
		renew.ExpectedLeaseExpiry, renew.ExpectedLeaseRevision = record.LeaseExpiry, record.LeaseRevision
		renew.NextLeaseExpiry = record.LeaseExpiry + 1
		renew.AcquireCertificateDigest = certificateDigest
		renewBytes := executionSessionPinCommand(machine.state.Binding, homeLedgerPinNode, epoch, sequence, renew)
		m.applyAt(m.next, raftmodel.EntryStamp{}, renewBytes)
		if completion, _ := openExecutionPinProof(t, machine, renewBytes); completion.ResultCode != ResultApplied {
			t.Fatalf("renew %d = %+v", sequence, completion)
		}
	}
	holder := SessionKey(replication.CommandAuthorityExecutionSession, []byte("pin-controller"), homeLedgerPinNode)
	view, found, err := sessionAt(pointSnapshot{live: m.fixture.system.Collection}, SessionStorageKey(holder), nil)
	if err != nil || !found || view.PhysicalSlotCount != window {
		t.Fatalf("holder ring: found=%t slots=%d err=%v, want a full ring of %d", found, view.PhysicalSlotCount, err, window)
	}
	if machine.state.HistoricalFenceCount < uint64(window)-2 {
		t.Fatalf("%d historical fences, want one per renewed coordinate", machine.state.HistoricalFenceCount)
	}
	pin, _, _ := machine.LookupExecutionPin(acquire.PinID)
	head, continuation := m.advanceToTerminalStage(head)
	releaseIndex := m.next
	script := newTerminalScript(t, m, head, continuation, pin, releaseIndex)
	fused := homeLedgerOuterAt(t, machine.state.Binding, 1, homeLedgerPinNode, script.fused)
	m.applyAt(releaseIndex, raftmodel.EntryStamp{}, fused)
	if completion := m.completion(fused); completion.ResultCode != ResultApplied {
		t.Fatalf("fused terminal at the minimum profile %+v", completion)
	}
	if _, found, err := sessionAt(pointSnapshot{live: m.fixture.system.Collection}, SessionStorageKey(holder), nil); err != nil || found {
		t.Fatalf("the released pin's holder session survived: found=%t err=%v", found, err)
	}
	if machine.state.HistoricalFenceCount != 0 || machine.state.HistoricalFenceSlots != 0 {
		t.Fatalf("historical fences left: %d rows, %d slots",
			machine.state.HistoricalFenceCount, machine.state.HistoricalFenceSlots)
	}
	if reopened := m.reopened(); !equalState(reopened.state, machine.state) {
		t.Fatalf("reopened state %+v, applied %+v", reopened.state, machine.state)
	}
}
