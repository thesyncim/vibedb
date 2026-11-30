package splitcontroller

import (
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// RetainedPruneKeyLimit is the largest delete batch every relation of the
// plan's source admits in one command. The pruner plans one relation's keys
// per command and the source's state machine refuses a relation batch above
// that relation's distinct-mutation limit, so the planner and the proposer
// must both stay within the smallest one.
func (p *Plan) RetainedPruneKeyLimit() int {
	if p == nil || p.sourceAuthority == nil {
		return replicatedstate.MaxDistinctMutations
	}
	return retainedPruneKeyLimit(p.sourceAuthority.Schema.SQL)
}

func retainedPruneKeyLimit(source sqldriver.ReplicatedShardStoreIdentity) int {
	limit := replicatedstate.MaxDistinctMutations
	if documents := source.UserLimits.MaxBatchDocuments; documents > 0 && documents < limit {
		limit = documents
	}
	for index := range source.Relations {
		if documents := source.Relations[index].Limits.MaxBatchDocuments; documents > 0 && documents < limit {
			limit = documents
		}
	}
	return limit
}
