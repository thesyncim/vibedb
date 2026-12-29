//go:build !norepl

package driver

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/store/durable"
)

func TestReplicationHooksDefault(t *testing.T) {
	h := defaultReplicationHooks
	if h == nil || !h.Enabled() {
		t.Fatalf("defaultReplicationHooks.Enabled() = false, want true")
	}
	if got := h.SystemTableName(); got != replicatedstate.SystemTableName {
		t.Fatalf("SystemTableName() = %q, want %q", got, replicatedstate.SystemTableName)
	}
	if got := h.TransitionCaptureTableName(); got != replicatedstate.TransitionCaptureTableName {
		t.Fatalf("TransitionCaptureTableName() = %q, want %q", got, replicatedstate.TransitionCaptureTableName)
	}
	if !h.IsSystemTable(replicatedstate.SystemTableName) {
		t.Fatal("IsSystemTable(SystemTableName) = false, want true")
	}
	if !h.IsSystemTable(replicatedstate.TransitionCaptureTableName) {
		t.Fatal("IsSystemTable(TransitionCaptureTableName) = false, want true")
	}
	if h.IsSystemTable("items") {
		t.Fatal("IsSystemTable(items) = true, want false")
	}
	if h.HasReplicatedApply(nil) || h.HasChildStageClaim(nil) || h.HasActiveReadCut(nil) {
		t.Fatal("nil receivers should report false")
	}

	d := &database{}
	if h.HasReplicatedApply(d) || h.HasChildStageClaim(d) {
		t.Fatal("empty database should report false")
	}
	d.setReplicatedApplyTable(new(durable.Table))
	d.setReplicatedChildStageClaim(new(ReplicatedChildStage))
	if !h.HasReplicatedApply(d) || !h.HasChildStageClaim(d) {
		t.Fatal("populated database should report true")
	}

	st := &txTable{}
	if h.HasActiveReadCut(st) {
		t.Fatal("empty txTable should report false")
	}
	st.readCut = replReadCutAdapter{cut: new(replicatedstate.DataReadCut)}
	if !h.HasActiveReadCut(st) {
		t.Fatal("txTable with readCut should report true")
	}

	if allocs := testing.AllocsPerRun(100, func() {
		if !h.Enabled() || !h.IsSystemTable(replicatedstate.SystemTableName) || !h.HasReplicatedApply(d) || !h.HasActiveReadCut(st) {
			t.Fatal("unexpected hook result")
		}
	}); allocs != 0 {
		t.Fatalf("ReplicationHooks warm allocs/run = %.2f, want 0", allocs)
	}
}
