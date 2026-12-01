package replicatedstate

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/replication"
)

// TestTransactionChecksPreventWriteSkewAcrossGroups runs the classic write
// skew over two independent groups: T1 checks x absent on group 0 and writes
// y on group 1, while T2 checks y absent on group 1 and writes x on group 0.
// Across every interleaving of the four fused prepares, the check intents
// make at least one vote reject, so both never commit.
func TestTransactionChecksPreventWriteSkewAcrossGroups(t *testing.T) {
	x, y := []byte("skew-x"), []byte("skew-y")
	t1, t2 := transactionCodecID(220), transactionCodecID(221)
	type prepare struct {
		group int
		id    distributedtxn.ID
		batch []replication.RelationMutationBatch
	}
	put := func(key []byte) []replication.RelationMutationBatch {
		return intentConflictPutBatches(key, `{"email":"skew@example.com"}`)
	}
	check := func(key []byte) []replication.RelationMutationBatch {
		return []replication.RelationMutationBatch{{Relation: 1, Mutations: []replication.Mutation{checkAbsent(key)}}}
	}
	prepares := []prepare{{0, t1, check(x)}, {1, t1, put(y)}, {0, t2, put(x)}, {1, t2, check(y)}}
	var permute func([]int, int, func([]int))
	permute = func(order []int, at int, visit func([]int)) {
		if at == len(order) {
			visit(order)
			return
		}
		for index := at; index < len(order); index++ {
			order[at], order[index] = order[index], order[at]
			permute(order, at+1, visit)
			order[at], order[index] = order[index], order[at]
		}
	}
	orders, bothAborted := 0, 0
	permute([]int{0, 1, 2, 3}, 0, func(order []int) {
		orders++
		groups := [2]relationBundleFixture{newRelationBundleFixture(t, true), newRelationBundleFixture(t, true)}
		next := [2]uint64{3, 3}
		votes := map[distributedtxn.ID]int{}
		prepared := map[[2]int]bool{}
		for _, step := range order {
			p := prepares[step]
			code, _, err := applyTransactionCommandCode(t, groups[p.group].machine, next[p.group],
				fusedPrepareCommand(t, groups[p.group], p.id, p.batch))
			next[p.group]++
			if err != nil || code != ResultApplied && code != ResultIndexConflict {
				t.Fatalf("order %v step %d code=%d err=%v", order, step, code, err)
			}
			if code == ResultApplied {
				votes[p.id]++
				prepared[[2]int{p.group, int(p.id[0])}] = true
			}
		}
		commits := 0
		for _, id := range []distributedtxn.ID{t1, t2} {
			commit := votes[id] == 2
			if commit {
				commits++
			}
			operation := distributedtxn.ReplicatedAbortReleaseTarget
			if commit {
				operation = distributedtxn.ReplicatedApplyReleaseTarget
			}
			for group := range groups {
				if !prepared[[2]int{group, int(id[0])}] {
					continue
				}
				applyTransactionCommand(t, groups[group].machine, next[group],
					fusedFinishCommand(t, groups[group], id, operation))
				next[group]++
			}
		}
		if commits > 1 {
			t.Fatalf("order %v: both write-skew transactions committed", order)
		}
		if commits == 0 {
			bothAborted++
		}
		for group := range groups {
			if groups[group].machine.state.TransactionIntentRows != 0 {
				t.Fatalf("order %v group %d kept intents: %+v", order, group, groups[group].machine.state)
			}
		}
		_, xFound, _ := groups[0].base.Collection.AppendRaw(nil, x)
		_, yFound, _ := groups[1].base.Collection.AppendRaw(nil, y)
		if xFound && yFound {
			t.Fatalf("order %v: write skew published both rows", order)
		}
	})
	t.Logf("interleavings=%d both-aborted=%d", orders, bothAborted)
}
