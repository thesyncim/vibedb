//go:build !norepl

package driver

import (
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/requestledger"
)

func TestReplicatedOpenRequestScanUsesPublicationAndActivationFences(t *testing.T) {
	identity := requestledger.Digest{1}
	for _, apply := range []*ReplicatedApply{nil, {}} {
		if _, err := apply.ScanOpenRequestHeads(identity, requestledger.RequestKey{}, 1, 1); !errors.Is(err, ErrReplicatedApplyClosed) {
			t.Fatalf("absent owner scan err=%v", err)
		}
	}
	_, database, base := bindReplicatedApplyTestRoot(t, "open-request-scan")
	defer database.Close()
	apply, _, err := database.OpenReplicatedApply(base, testReplicatedApplyBootstrap(), testReplicatedApplyOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer apply.Close()
	if _, err = apply.ScanOpenRequestHeads(identity, requestledger.RequestKey{}, 1, 1); !errors.Is(err, replicatedstate.ErrWrongBinding) {
		t.Fatalf("uninitialized owner scan err=%v", err)
	}
	if _, err = apply.InstallSnapshot(testReplicatedApplyBootstrap()); err != nil {
		t.Fatal(err)
	}
	// The fixture group serves no ledger range: the scan is refused by the
	// state machine, not by the forwarder.
	got, err := apply.ScanOpenRequestHeads(identity, requestledger.RequestKey{}, 1, 1)
	want, wantErr := apply.machine.ScanOpenRequestHeads(identity, requestledger.RequestKey{}, 1, 1)
	if !errors.Is(err, replicatedstate.ErrWrongBinding) || !errors.Is(wantErr, replicatedstate.ErrWrongBinding) ||
		len(got.Requests) != 0 || len(want.Requests) != 0 {
		t.Fatalf("non-ledger scan=%+v/%v machine=%+v/%v", got, err, want, wantErr)
	}
	apply.activationBasePending[0] = 1
	if _, err = apply.ScanOpenRequestHeads(identity, requestledger.RequestKey{}, 1, 1); err == nil ||
		errors.Is(err, replicatedstate.ErrWrongBinding) {
		t.Fatalf("scan crossed an uninstalled activation base: %v", err)
	}
	apply.activationBasePending = [32]byte{}
	apply.walBaseState = walBaseSelectActive
	if _, err = apply.ScanOpenRequestHeads(identity, requestledger.RequestKey{}, 1, 1); !errors.Is(err, ErrReplicatedApplyBusy) {
		t.Fatalf("WAL selection scan err=%v", err)
	}
	apply.walBaseState = walBaseIdle
	if err = apply.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err = apply.ScanOpenRequestHeads(identity, requestledger.RequestKey{}, 1, 1); !errors.Is(err, ErrReplicatedApplyClosed) {
		t.Fatalf("closed owner scan err=%v", err)
	}
}
