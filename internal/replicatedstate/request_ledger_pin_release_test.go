package replicatedstate

import (
	"bytes"
	"crypto/sha256"
	"os"
	"path/filepath"
	"sort"
	"testing"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/store/durable"
)

// injectActivePin writes, at meta, the active pin record and active row that
// acquire's apply leaves, with their counters: a fixture for a cut whose
// request rows are seeded directly.
func injectActivePin(t *testing.T, machine *Machine, meta raftmodel.ApplyMeta, acquire executionpin.Command) executionpin.Record {
	t.Helper()
	raw, err := executionpin.AppendCommand(nil, acquire)
	if err != nil {
		t.Fatal(err)
	}
	transition := executionpin.Apply(executionpin.Record{}, false, acquire, meta.Index,
		hlc.Timestamp{Logical: 1}, executionpin.Digest(sha256.Sum256([]byte("injected pin authority"))),
		executionpin.Digest(sha256.Sum256(raw)))
	if transition.Reason != executionpin.ReasonApplied || transition.Record.Status != executionpin.StatusActive {
		t.Fatalf("injected acquire %+v", transition)
	}
	encoded, err := executionpin.AppendRecord(nil, transition.Record)
	if err != nil {
		t.Fatal(err)
	}
	recordKey, activeKey := executionPinRecordStorageKey(acquire.PinID), executionPinActiveStorageKey(transition.Record)
	activeValue := sha256.Sum256(encoded)
	rows := []transactionRowMutation{
		newTransactionPut(recordKey[:], encoded), newTransactionPut(activeKey[:], activeValue[:]),
	}
	sort.Slice(rows, func(i, j int) bool { return bytes.Compare(rows[i].key, rows[j].key) < 0 })
	next := machine.nextState(meta, RecordNormal, normalEntryDigest(meta, []byte("active-pin fixture")))
	next.ExecutionPinRecordCount++
	next.ActiveExecutionPinCount++
	next.ExecutionPinResidentBytes += uint64(len(recordKey) + len(encoded) + len(activeKey) + len(activeValue))
	if err = machine.persistTransitionRows(next, nil, commandPlan{dataChainDigest: next.DataChainDigest}, rows); err != nil {
		t.Fatal(err)
	}
	return transition.Record
}

// Seed the fixture at a fully authenticated prepared cut; the tested atomic
// release and takeover both execute through the real Machine.ApplyNormal and
// its single durable system transaction, not through a fake CAS implementation.
func seedPreparedPinLedger(t *testing.T, f machineFixture) (requestledger.HeadRecord, requestledger.PreparedTerminalRecord, executionpin.Record) {
	t.Helper()
	head, continuation, prepared, binding := requestLedgerPreparedForExecutionPinRows(t)
	if _, err := f.machine.InstallSnapshot(f.bootstrap); err != nil {
		t.Fatal(err)
	}
	applySessionOpen(t, f.machine, 2, executionPinSessionPrototype(f.binding, id128(0xd0)))
	pinID, _ := executionpin.DerivePinID(binding)
	acquire := executionpin.Command{Operation: executionpin.OperationAcquire, Binding: binding, PinID: pinID,
		AuthorityNode: executionpin.ID(id128(0xd0)), AuthorityGeneration: 7,
		NextController: executionpin.ID(id128(0xe0)), NextControllerEpoch: 1, NextLeaseExpiry: 1}
	// The cut is seeded row by row: the pin as its acquisition at index 3
	// leaves it, then the prepared request's ledger rows at index 4.
	pin := injectActivePin(t, f.machine, normalMeta(3), acquire)
	var err error
	home, _ := requestledger.Home(head.Key)
	headRaw, _ := requestledger.AppendHead(nil, head)
	contRaw, _ := requestledger.AppendContinuation(nil, continuation)
	preparedRaw, _ := requestledger.AppendPreparedTerminal(nil, prepared)
	openKey, err := requestledger.AppendOpenRequestKey(nil, head.Key)
	if err != nil {
		t.Fatal(err)
	}
	rows := []transactionRowMutation{
		newTransactionPut(requestledger.AppendHeadKey(nil, home, head.KeyDigest), headRaw),
		newTransactionPut(requestledger.AppendContinuationKey(nil, home, head.KeyDigest), contRaw),
		newTransactionPut(requestledger.AppendPreparedTerminalKey(nil, home, head.KeyDigest), preparedRaw),
		// A prepared head is open, so the seeded cut carries its index row.
		newTransactionPut(openKey, requestLedgerOpenRequestValue[:]),
	}
	sort.Slice(rows, func(i, j int) bool { return bytes.Compare(rows[i].key, rows[j].key) < 0 })
	scan := newRequestLedgerImageScanner(f.machine.options.RequestLedgerCapacityBytes, f.machine.options.RequestLedgerCleanupReserveBytes, f.machine.options.RequestLedgerRange)
	for _, row := range rows {
		if row.key[0] == requestledger.OpenRequestStoragePrefix {
			err = scan.observeOpenRequest(row.key, row.value)
		} else {
			err = scan.observe(row.key, row.value)
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	if err = scan.finish(State{RequestLedgerRows: scan.rows, RequestLedgerResidentBytes: scan.resident,
		RequestLedgerReservedBytes: scan.reserved}); err != nil {
		t.Fatal(err)
	}
	next := f.machine.nextState(normalMeta(4), RecordNormal, normalEntryDigest(normalMeta(4), []byte("prepared-fixture")))
	next.RequestLedgerRows, next.RequestLedgerResidentBytes, next.RequestLedgerReservedBytes = scan.rows, scan.resident, scan.reserved
	if err = f.machine.persistTransitionRows(next, nil, commandPlan{dataChainDigest: next.DataChainDigest}, rows); err != nil {
		t.Fatal(err)
	}
	return head, prepared, pin
}

func TestRequestLedgerReleaseOrdersTakeoverAtomically(t *testing.T) {
	for _, recoverFirst := range []bool{false, true} {
		t.Run(map[bool]string{false: "release-first", true: "recover-first"}[recoverFirst], func(t *testing.T) {
			f := newRequestLedgerMachineFixture(t, 64<<20)
			head, prepared, pin := seedPreparedPinLedger(t, f)
			acquire, _ := pin.AcquireCertificate()
			acquireDigest, _ := executionpin.AcquireCertificateDigest(acquire)
			release := executionpin.Command{Operation: executionpin.OperationRelease, Binding: pin.Binding, PinID: pin.PinID,
				AuthorityNode: executionpin.ID(id128(0xd0)), AuthorityGeneration: 7,
				ExpectedController: pin.Controller, ExpectedControllerEpoch: pin.ControllerEpoch,
				ExpectedLeaseExpiry: pin.LeaseExpiry, ExpectedLeaseRevision: pin.LeaseRevision,
				PrepareTerminalDigest: executionpin.Digest(prepared.PreparedDigest), AcquireCertificateDigest: acquireDigest}
			releaseBytes, err := executionpin.AppendCommand(nil, release)
			if err != nil {
				t.Fatal(err)
			}
			intent, err := requestledger.NewSchemaPinRelease(head, prepared, head.Revision+1, releaseBytes)
			if err != nil {
				t.Fatal(err)
			}
			payload, _ := requestledger.AppendSchemaPinRelease(nil, intent)
			home, _ := requestledger.Home(head.Key)
			inner, err := requestledger.AppendCommand(nil, requestledger.Command{Operation: requestledger.OperationReleaseSchemaPin,
				ExpectedRevision: head.Revision, Revision: intent.Revision, KeyDigest: head.KeyDigest, RequestDigest: head.RequestDigest, PlanRoot: head.PlanRoot,
				SubjectDigest: intent.RecordDigest, ExpectedRangeIdentity: f.machine.options.RequestLedgerRange.Identity, Home: home, Payload: payload})
			if err != nil {
				t.Fatal(err)
			}
			outer := commandValue(f.binding, 1)
			outer.ClientID = id128(0xd0)
			outer.Kind, outer.AuthorityClass, outer.Batches, outer.RequestLedger = replication.CommandRequestLedger, replication.CommandAuthorityRequestLedger, nil, inner
			outer.Fingerprint = sha256.Sum256(inner)
			atomicReleaseBytes := encodeCommand(t, outer)
			recover := release
			recover.Operation, recover.PrepareTerminalDigest = executionpin.OperationRecover, executionpin.Digest{}
			// The acquisition's expiry is wall 1 on the commit clock; both
			// contenders apply at stamps past it, so the takeover is admitted
			// and only the order decides which one wins.
			recover.NextController, recover.NextControllerEpoch, recover.NextLeaseExpiry = executionpin.ID(id128(0xe1)), 2, 100
			recoverBytes := executionPinCommand(f.binding, id128(0xd0), 2, 2, recover)
			first, second := atomicReleaseBytes, recoverBytes
			if recoverFirst {
				first, second = recoverBytes, atomicReleaseBytes
			}
			before := f.machine.state
			foreign := outer
			foreign.ClientID = id128(0xfa)
			if _, err = f.machine.ApplyNormal(normalMeta(5), encodeCommand(t, foreign)); err != nil {
				t.Fatal(err)
			}
			unchanged, found, err := f.machine.LookupExecutionPin(pin.PinID)
			if err != nil || !found || unchanged != pin || f.machine.state.RequestLedgerRows != before.RequestLedgerRows {
				t.Fatal("another gateway released a pin using the original gateway's authority", err)
			}
			for i, command := range [][]byte{first, second} {
				if _, err = f.machine.ApplyNormal(stampedMeta(uint64(6+i), absoluteStamp(int64(10+i), 0)), command); err != nil {
					t.Fatal(err)
				}
			}
			got, found, err := f.machine.LookupExecutionPin(pin.PinID)
			if err != nil || found != recoverFirst {
				t.Fatal("pin after both contenders: found", found, err)
			}
			intentKey := requestledger.AppendSchemaPinReleaseKey(nil, home, head.KeyDigest)
			receiptBytes, intentFound, err := f.system.Collection.AppendRaw(nil, intentKey)
			if err != nil {
				t.Fatal(err)
			}
			if recoverFirst {
				if got.ControllerEpoch != 2 || got.PrepareTerminalDigest != (executionpin.Digest{}) || intentFound {
					t.Fatal("stale release partially published")
				}
				if f.machine.state.RequestLedgerRows != before.RequestLedgerRows || f.machine.state.RequestLedgerResidentBytes != before.RequestLedgerResidentBytes {
					t.Fatal("rejected release changed ledger budget")
				}
				return
			}
			if !intentFound {
				t.Fatal("atomic release did not fence takeover")
			}
			receipt, err := requestledger.OpenSchemaPinRelease(receiptBytes)
			if err != nil || receipt.Phase != requestledger.SchemaPinReleased || !requestLedgerSchemaReleaseEvidenceAvailable(receipt) {
				t.Fatal("atomic release lost its authenticated certificate", err)
			}
			if f.machine.state.ExecutionPinRecordCount != 0 || f.machine.state.ActiveExecutionPinCount != 0 || f.machine.state.ExecutionPinResidentBytes != 0 {
				t.Fatal("atomic release did not delete the pin record and its accounting")
			}
			// Close the actual system collection and reopen its journal/image.
			if err = f.system.Collection.Close(); err != nil {
				t.Fatal(err)
			}
			file, err := os.OpenFile(filepath.Join(f.dir, "system.vdb"), os.O_RDWR, 0)
			if err != nil {
				t.Fatal(err)
			}
			defer file.Close()
			collection, err := durable.Open(file, durable.Options{OpaqueValues: true, MaxDocumentBytes: requestledger.MaxCommandBytes, MaxBatchDocuments: requestledger.MaxAckGCDeleteRows + 8, MaxBatchBytes: 128 << 20, ResidentBytes: 192 << 20})
			if err != nil {
				t.Fatal(err)
			}
			defer collection.Close()
			f.system = systemTargetOf(collection)
			reopened, err := Open(f.binding, f.bootstrap, f.system, UserCollection{Name: "docs", Target: f.user}, f.log, f.machine.options)
			if err != nil {
				t.Fatal("machine reopen", err)
			}
			active, err := reopened.ScanActiveExecutionPins(pin.Binding.LedgerHomeGroup, executionpin.PinID{}, 1, 1)
			if err != nil || len(active.Records) != 0 {
				t.Fatal("released pin reappeared in active index after reopen", err)
			}
			beforeRetry := reopened.state
			if _, err = reopened.ApplyNormal(normalMeta(8), atomicReleaseBytes); err != nil {
				t.Fatal(err)
			}
			_, found, err = reopened.LookupExecutionPin(pin.PinID)
			if err != nil || found || reopened.state.ExecutionPinRecordCount != 0 || reopened.state.RequestLedgerResidentBytes != beforeRetry.RequestLedgerResidentBytes || reopened.state.RequestLedgerRows != beforeRetry.RequestLedgerRows {
				t.Fatal("lost-reply replay after restart changed release or budgets", err)
			}
		})
	}
}
