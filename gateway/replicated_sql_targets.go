package gateway

import (
	"bytes"
	"slices"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

func (p *replicatedSQLPlanner) appendMutation(route ReplicatedRoute, bits uint8, scope distributedtxn.IntentScope,
	relation replication.RelationID, mutation replication.Mutation, hint int, table, uniqueIndex string) error {
	target, err := p.addToBatch(route, bits, scope, relation, mutation, hint)
	if err != nil {
		return err
	}
	if err := p.admitMutation(mutation); err != nil {
		return err
	}
	p.ws.identities = append(p.ws.identities, replicatedSQLMutationIdentity{
		target: target, relation: relation, key: mutation.Key, table: table, uniqueIndex: uniqueIndex, kind: mutation.Kind,
	})
	return nil
}

func (p *replicatedSQLPlanner) finishTargets() error {
	identities, targets := p.ws.identities, p.targets
	slices.SortFunc(identities, func(left, right replicatedSQLMutationIdentity) int {
		if left.target != right.target {
			return left.target - right.target
		}
		if left.relation < right.relation {
			return -1
		}
		if left.relation > right.relation {
			return 1
		}
		return bytes.Compare(left.key, right.key)
	})
	for index := 1; index < len(identities); index++ {
		prior, current := identities[index-1], identities[index]
		if prior.target == current.target && prior.relation == current.relation &&
			bytes.Equal(prior.key, current.key) {
			if prior.uniqueIndex != "" &&
				prior.kind == replication.MutationPutAbsentOrEqual &&
				current.kind == replication.MutationPutAbsentOrEqual {
				return &ReplicatedDataRefusalError{
					Code:  replicatedstate.ResultUniqueIndexViolation,
					Table: prior.table,
					Index: prior.uniqueIndex,
					cause: sqldriver.ErrUniqueConstraint,
				}
			}
			return ErrReplicatedSQLTransactionDuplicate
		}
	}

	for index := range targets {
		slices.SortFunc(targets[index].Batches, func(
			left, right replication.RelationMutationBatch,
		) int {
			return int(left.Relation) - int(right.Relation)
		})
		targets[index].IntentScopes = coalesceIntentScopes(targets[index].IntentScopes)
		if len(targets[index].IntentScopes) == 0 ||
			len(targets[index].IntentScopes) > distributedtxn.MaxIntentScopes {
			return ErrReplicatedSQLTransactionUnsupported
		}
	}
	if p.committedPreimageRead && !preparedDirectFullRowGuard(targets) {
		return errPreparedDirectFallback
	}

	if p.returning && len(targets) > 0 {
		targets[0].ReturningDocs = p.returningDocs
		targets[0].NeedsReturnDocs = p.needsReturnDocs
	}
	p.ws.insertDocBorrowed = len(targets) > 0 && len(p.ws.insertDocArena) > 0
	return nil
}

// Each target owns its replica addresses, first batch and first intent scope.
// Keep the common case together and grow only the vectors that need more space.
type replicatedSQLTargetStorage struct {
	replicas [ServingReplicaCount]ReplicatedEndpoint
	batches  [1]replication.RelationMutationBatch
	scopes   [1]distributedtxn.IntentScope
}

func (p *replicatedSQLPlanner) addTarget(route ReplicatedRoute, bits uint8, hint int) int {
	index := len(p.targets)
	var store *replicatedSQLTargetStorage
	if index < len(p.storage) {
		store = &p.storage[index]
	} else {
		store = new(replicatedSQLTargetStorage)
	}
	route.Replicas = append(store.replicas[:0], route.Replicas...)
	route.Replicas = slices.Clip(route.Replicas)
	p.targets = append(p.targets, ReplicatedTransactionTarget{
		Route: route, BucketBits: bits,
		Batches:      store.batches[:0],
		IntentScopes: slices.Grow(store.scopes[:0], hint),
	})
	if p.byGroup != nil {
		p.byGroup[route.Group] = index
	} else if len(p.targets) == 16 {
		p.byGroup = make(map[raftmember.GroupKey]int, len(p.targets))
		for i := range p.targets {
			p.byGroup[p.targets[i].Route.Group] = i
		}
	}
	return index
}

func (p *replicatedSQLPlanner) addToBatch(
	route ReplicatedRoute,
	bucketBits uint8,
	scope distributedtxn.IntentScope,
	relation replication.RelationID,
	mutation replication.Mutation,
	mutationHint int,
) (int, error) {
	if relation == 0 || bucketBits == 0 ||
		!distributedtxn.ValidateIntentScope(scope, bucketBits) {
		return -1, ErrReplicatedSQLTransactionUnsupported
	}
	if mutationHint < 1 {
		mutationHint = 1
	}
	targetIndex := p.targetIndex(route.Group)
	if targetIndex < 0 {
		targetIndex = p.addTarget(route, bucketBits, mutationHint)
	} else if !sameReplicatedSQLRoute(
		p.targets[targetIndex].Route, route,
	) || p.targets[targetIndex].BucketBits != bucketBits {
		return -1, ErrReplicatedSQLTransactionUnsupported
	}

	builder := &p.targets[targetIndex]
	batchIndex := replicatedSQLRelationBatch(builder.Batches, relation)
	if batchIndex < 0 {
		if len(builder.Batches) == replication.MaxRelationBatches {
			return -1, ErrTransactionMutationLimit
		}
		builder.Batches = append(builder.Batches, replication.RelationMutationBatch{
			Relation:  relation,
			Mutations: make([]replication.Mutation, 0, mutationHint),
		})
		batchIndex = len(builder.Batches) - 1
	}
	batch := &builder.Batches[batchIndex]
	if len(batch.Mutations) >= replicatedstate.MaxDistinctMutations {
		return -1, ErrTransactionMutationLimit
	}
	batch.Mutations = append(batch.Mutations, mutation)
	builder.IntentScopes = append(builder.IntentScopes, scope)
	return targetIndex, nil
}

func (p *replicatedSQLPlanner) admitMutation(mutation replication.Mutation) error {
	if p.mutationCount >= p.profile.MaxTransactionMutations {
		return ErrTransactionMutationLimit
	}
	itemBytes := uint64(len(mutation.Key)) + uint64(len(mutation.Value))
	if mutation.Kind == replication.MutationDeleteDigestEqual ||
		mutation.Kind == replication.MutationPutDigestEqual ||
		mutation.Kind == replication.MutationCheckDigestEqual {
		itemBytes += replication.MutationDigestCompareBytes
	}
	if p.mutationBytes > p.profile.MaxTransactionBytes ||
		itemBytes > p.profile.MaxTransactionBytes-p.mutationBytes {
		return ErrTransactionByteLimit
	}
	p.mutationCount++
	p.mutationBytes += itemBytes
	return nil
}

func (p *replicatedSQLPlanner) targetIndex(group raftmember.GroupKey) int {
	if p.byGroup != nil {
		if index, ok := p.byGroup[group]; ok {
			return index
		}
		return -1
	}
	for index := range p.targets {
		if p.targets[index].Route.Group == group {
			return index
		}
	}
	return -1
}

func replicatedSQLRelationBatch(
	batches []replication.RelationMutationBatch,
	relation replication.RelationID,
) int {
	for index := range batches {
		if batches[index].Relation == relation {
			return index
		}
	}
	return -1
}

func sameReplicatedSQLRoute(left, right ReplicatedRoute) bool {
	return left.Distribution == right.Distribution && left.Shard == right.Shard &&
		left.Group == right.Group && left.AllocationGeneration == right.AllocationGeneration &&
		left.Command == right.Command && left.RangeIdentity == right.RangeIdentity &&
		left.LineageDigest == right.LineageDigest &&
		left.ForwardingRuleDigest == right.ForwardingRuleDigest
}
