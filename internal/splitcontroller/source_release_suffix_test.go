package splitcontroller

import (
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/replication"
)

// A client write to the retained range after publication and before the first
// prune cursor is captured like any later write: the first prune step is
// admitted from the capture suffix and the pruner keeps the write while it
// deletes the moved rows.
func TestReconcileAdmitsFirstPruneAfterRetainedWrite(t *testing.T) {
	h := newReleaseSplitHarness(t)
	retained := distribution.KeyRange{End: distribution.KeyspaceEnd{Point: releaseMid1}}
	written := ""
	observe := func(_ *Plan, observed Observation, _ Action, err error) {
		if written != "" || err != nil || observed.Prune != nil || observed.Certificate == nil {
			return
		}
		before := h.root.currentState(t).Applied
		key, value, next := e2eDocInRange(t, h.prog, retained, "retained-write", h.next)
		h.next = next
		h.root.applyUserBatches(t, replication.RelationMutationBatch{Relation: 1, Mutations: []replication.Mutation{{
			Kind: replication.MutationPut, Key: []byte(key), Value: value,
		}}})
		after := h.root.currentState(t)
		if after.Applied <= before || after.DataChainDigest == observed.SourceState.DataChainDigest {
			t.Fatalf("retained write did not apply: applied %d -> %d", before, after.Applied)
		}
		written = key
	}
	h.splitRoot(&e2eReleaseFaults{observe: observe})
	if written == "" {
		t.Fatal("no observation between publication and the first prune cursor")
	}
	rows := h.root.readAllRows(t, 0)
	if _, ok := rows[written]; !ok {
		t.Fatalf("retained write %q was pruned", written)
	}
	var workspace distribution.DocumentPointWorkspace
	for key, value := range rows {
		point, err := h.prog.Point(value, &workspace)
		if err != nil {
			t.Fatal(err)
		}
		if !retained.Contains(point) {
			t.Fatalf("moved row %q survived the retained prune", key)
		}
	}
}
