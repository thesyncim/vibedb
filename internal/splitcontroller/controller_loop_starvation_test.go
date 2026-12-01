package splitcontroller

import (
	"context"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/gateway"
)

// One row that fails every pass is recorded on that row; the pass still
// advances the rows after it, and reports the failure.
func TestDirectControllerPassFailingRowDoesNotStarveLaterRows(t *testing.T) {
	_, base, observer, router, splitRecord := newDirectControllerLoopFixture(t)
	stuck := [32]byte{0x01}
	rowErr := errors.New("row read failed")
	directory := &mixedControllerDirectory{
		testControllerCatalog: base,
		ids:                   [][32]byte{stuck, splitRecord.ID},
		errors:                map[[32]byte]error{stuck: rowErr},
	}
	controller, err := NewControllerService(directory, observer, router)
	if err != nil {
		t.Fatal(err)
	}
	pass, err := RunDirectControllerPass(context.Background(), directory, controller)
	if !errors.Is(err, rowErr) || pass.Triggered != 1 || pass.Progressed != 1 ||
		base.record.State != gateway.ReplicatedOperationRunning {
		t.Fatalf("later row starved: pass=%+v split=%+v err=%v", pass, base.record, err)
	}
	if len(pass.Faults) != 1 || pass.Faults[0].Operation != stuck || !errors.Is(pass.Faults[0].Err, rowErr) {
		t.Fatalf("fault not recorded on its row: %+v", pass.Faults)
	}
}

func TestRemoteControllerPassFailingRowDoesNotStarveLaterRows(t *testing.T) {
	_, base, _, _, splitRecord := newReplicatedProjectionControllerLoopFixture(t)
	bad := splitRecord
	bad.ID[0]++ // the directory entry and its record disagree
	directory := &mixedControllerDirectory{
		testControllerCatalog: base,
		ids:                   [][32]byte{{0x02}, splitRecord.ID},
		records:               map[[32]byte]gateway.ReplicatedOperationRecord{{0x02}: bad},
	}
	client := newRecordingControllerTriggerClient()
	pass, err := RunControllerPass(context.Background(), directory, client)
	if !errors.Is(err, ErrControllerTrigger) || pass.Triggered != 1 || client.calls != 1 ||
		client.request.Operation != splitRecord.ID {
		t.Fatalf("later row starved: pass=%+v calls=%d err=%v", pass, client.calls, err)
	}
	if len(pass.Faults) != 1 || pass.Faults[0].Operation != ([32]byte{0x02}) {
		t.Fatalf("fault not recorded on its row: %+v", pass.Faults)
	}
}
