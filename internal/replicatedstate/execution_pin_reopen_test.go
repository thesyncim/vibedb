package replicatedstate

import (
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store/durable"
)

// acquireActivePinForReopen opens client's pin session at index, seals
// pinBinding's request at index+1 and acquires its pin through that session
// at index+2: one session per pin.
func acquireActivePinForReopen(t *testing.T, machine *Machine, binding Binding, client replication.ID128, index uint64, pinBinding executionpin.Binding) ([]byte, executionpin.Record) {
	t.Helper()
	applySessionOpen(t, machine, index, executionPinSessionPrototype(binding, client))
	pinBinding = sealExecutionPinRequest(t, machine, binding, index+1, pinBinding)
	pin, err := executionpin.DerivePinID(pinBinding)
	if err != nil {
		t.Fatal(err)
	}
	command := executionPinCommand(binding, client, index, 2, executionpin.Command{
		Operation: executionpin.OperationAcquire, Binding: pinBinding, PinID: pin,
		AuthorityNode: executionpin.ID(client), AuthorityGeneration: 7,
		NextController: executionpin.ID(client), NextControllerEpoch: 1, NextLeaseExpiry: 97,
	})
	if _, err = machine.ApplyNormal(normalMeta(index+2), command); err != nil {
		t.Fatal(err)
	}
	outer, proof := openExecutionPinProof(t, machine, command)
	if outer.ResultCode != ResultApplied || proof.Status != executionpin.StatusActive {
		t.Fatalf("active acquisition: outer=%+v proof=%+v", outer, proof)
	}
	record, found, err := machine.LookupExecutionPin(pin)
	if err != nil || !found {
		t.Fatalf("active record: found=%t err=%v", found, err)
	}
	return command, record
}

func TestExecutionPinActiveIndexSurvivesDurableReopen(t *testing.T) {
	store := newPersistentPinLedgerStore(t, 8, 2)
	defer store.close(t)
	if _, err := store.machine.InstallSnapshot(store.bootstrap); err != nil {
		t.Fatal(err)
	}
	var commands [2][]byte
	var records [2]executionpin.Record
	for index := range records {
		binding := executionPinTestBinding()
		binding.RequestKey = testExecutionPinRequestKey(byte(index + 1))
		commands[index], records[index] = acquireActivePinForReopen(t, store.machine, store.binding,
			id128(byte(0xd0+index)), uint64(2+3*index), binding)
	}
	wantState := store.machine.state
	for restart := 0; restart < 2; restart++ {
		store.reopen(t) // Close/reopen the actual collection files and transaction log.
		if store.machine.state.ExecutionPinRecordCount != wantState.ExecutionPinRecordCount ||
			store.machine.state.ExecutionPinResidentBytes != wantState.ExecutionPinResidentBytes ||
			store.machine.state.ActiveExecutionPinCount != 2 || store.machine.state.Applied != wantState.Applied {
			t.Fatalf("active pin accounting changed across durable reopen: got=%+v want=%+v", store.machine.state, wantState)
		}
		for index, record := range records {
			got, found, err := store.machine.LookupExecutionPin(record.PinID)
			if err != nil || !found || got != record {
				t.Fatalf("reopened pin %d: found=%t err=%v", index, found, err)
			}
			active, err := store.machine.ScanActiveExecutionPins(record.Binding.LedgerHomeGroup, executionpin.PinID{}, 2, 1)
			if err != nil || len(active.Records) != 2 || active.Records[0] != record && active.Records[1] != record {
				t.Fatalf("reopened active scope %d: rows=%d err=%v", index, len(active.Records), err)
			}
			outer, proof := openExecutionPinProof(t, store.machine, commands[index])
			if outer.ResultCode != ResultApplied || proof.Acquire.PinID != record.PinID {
				t.Fatal("retry proof lost its full pin identity across reopen")
			}
		}
	}
}

func TestExecutionPinReopenRejectsAlteredActiveIndex(t *testing.T) {
	for _, field := range []string{"scope", "pin", "digest"} {
		t.Run(field, func(t *testing.T) {
			fixture := newRequestLedgerMachineFixture(t, 64<<20)
			if _, err := fixture.machine.InstallSnapshot(fixture.bootstrap); err != nil {
				t.Fatal(err)
			}
			_, record := acquireActivePinForReopen(t, fixture.machine, fixture.binding, id128(0xd0), 2, executionPinTestBinding())
			key := executionPinActiveStorageKey(record)
			value, found, err := fixture.system.Collection.AppendRaw(nil, key[:])
			if err != nil || !found {
				t.Fatalf("active index: found=%t err=%v", found, err)
			}
			changed := key
			switch field {
			case "scope":
				changed[1] ^= 0xff
			case "pin":
				changed[len(changed)-1] ^= 0xff
			case "digest":
				value[0] ^= 0xff
			}
			if err = fixture.system.Collection.Update(func(batch *durable.WriteBatch) error {
				if err := batch.Delete(key[:]); err != nil {
					return err
				}
				return batch.Put(changed[:], value)
			}); err != nil {
				t.Fatal(err)
			}
			if _, err = Open(fixture.binding, fixture.bootstrap, fixture.system,
				UserCollection{Name: "docs", Target: fixture.user}, fixture.log, fixture.machine.options); !errors.Is(err, ErrExecutionPinStateCorrupt) {
				t.Fatalf("altered active %s accepted: %v", field, err)
			}
		})
	}
}
