package splitcontroller

import (
	"testing"

	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/internal/rangesplit"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
)

// The planner's batch and the proposer's command are sized from the same
// limit, and neither may exceed what any source relation applies.
func TestRetainedPruneKeyLimitIsTheSmallestRelationBatch(t *testing.T) {
	if rangesplit.DefaultRetainedPruneKeys > replicatedstate.MaxDistinctMutations {
		t.Fatalf("default prune batch %d exceeds the widest relation batch %d",
			rangesplit.DefaultRetainedPruneKeys, replicatedstate.MaxDistinctMutations)
	}
	var plan *Plan
	if got := plan.RetainedPruneKeyLimit(); got != replicatedstate.MaxDistinctMutations {
		t.Fatalf("limit without a source schema=%d", got)
	}
	relation := func(documents int) clusterdriver.ReplicatedShardRelationIdentity {
		return clusterdriver.ReplicatedShardRelationIdentity{
			Limits: clusterdriver.ReplicatedShardStoreLimits{MaxBatchDocuments: documents},
		}
	}
	for _, test := range []struct {
		name      string
		user      int
		relations []int
		want      int
	}{
		{"widest", 64, []int{64, 64}, 64},
		{"narrow base", 16, []int{16, 64}, 16},
		{"narrow index", 64, []int{64, 8}, 8},
		{"unset relation limit", 64, []int{0}, 64},
	} {
		source := clusterdriver.ReplicatedShardStoreIdentity{
			UserLimits: clusterdriver.ReplicatedShardStoreLimits{MaxBatchDocuments: test.user},
		}
		for _, documents := range test.relations {
			source.Relations = append(source.Relations, relation(documents))
		}
		if got := retainedPruneKeyLimit(source); got != test.want {
			t.Fatalf("%s: limit=%d want=%d", test.name, got, test.want)
		}
	}
}
