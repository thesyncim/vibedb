package gateway

import (
	"slices"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
)

func writeAccessScopes(
	bound *BoundWritePlan,
	target distribution.Target,
) (uint8, []distributedtxn.IntentScope) {
	if bound == nil {
		return 0, nil
	}
	bits, scopes := placementAccessScopes(
		bound.spec, bound.manifest, bound.constraints, bound.rowKeys, target,
	)
	if bits == 0 || len(bound.updateDoc) == 0 {
		return bits, scopes
	}
	key, err := writeDocShardKey(bound.updateDoc, bound.keyPointers)
	if err != nil {
		return 0, nil
	}
	mapper := distribution.NewNativeMapperWithBucketBits(bound.spec.Arity, bits)
	point, err := mapper.PointFor(key)
	if err != nil {
		return 0, nil
	}
	scopes = appendOwnedPointScope(scopes, point, bound.manifest, target, bits)
	scopes = coalesceIntentScopes(scopes)
	if len(scopes) == 0 || len(scopes) > distributedtxn.MaxIntentScopes {
		return wholeShardAccessScope(bound.manifest, target, bits)
	}
	return bits, scopes
}

func readAccessScopesInto(
	bound *BoundPlan,
	target distribution.Target,
	dst []distributedtxn.IntentScope,
) (uint8, []distributedtxn.IntentScope) {
	if bound == nil {
		return 0, nil
	}
	return placementAccessScopesInto(bound.spec, bound.manifest, bound.constraints, nil, target, dst)
}

func placementAccessScopes(
	spec distribution.DistributionSpec,
	manifest *distribution.Manifest,
	constraints distribution.BoundConstraints,
	rowKeys [][]distribution.Scalar,
	target distribution.Target,
) (uint8, []distributedtxn.IntentScope) {
	return placementAccessScopesInto(spec, manifest, constraints, rowKeys, target, nil)
}

func placementAccessScopesInto(
	spec distribution.DistributionSpec,
	manifest *distribution.Manifest,
	constraints distribution.BoundConstraints,
	rowKeys [][]distribution.Scalar,
	target distribution.Target,
	dst []distributedtxn.IntentScope,
) (uint8, []distributedtxn.IntentScope) {
	bits := spec.EffectiveBucketBits()
	mapper := distribution.NewNativeMapperWithBucketBits(spec.Arity, bits)
	var scopes []distributedtxn.IntentScope
	if len(rowKeys) != 0 {
		if cap(dst) >= min(len(rowKeys), distributedtxn.MaxIntentScopes) {
			scopes = dst[:0]
		} else {
			scopes = make([]distributedtxn.IntentScope, 0, min(len(rowKeys), distributedtxn.MaxIntentScopes))
		}
		for i := range rowKeys {
			point, err := mapper.PointFor(rowKeys[i])
			if err != nil {
				return wholeShardAccessScopeInto(manifest, target, bits, dst)
			}
			scopes = appendOwnedPointScope(scopes, point, manifest, target, bits)
		}
	} else {
		var ok bool
		scopes, ok = finiteConstraintScopesInto(constraints, mapper, manifest, target, bits, dst)
		if !ok {
			return wholeShardAccessScopeInto(manifest, target, bits, dst)
		}
	}
	scopes = coalesceIntentScopes(scopes)
	if len(scopes) == 0 || len(scopes) > distributedtxn.MaxIntentScopes {
		return wholeShardAccessScopeInto(manifest, target, bits, dst)
	}
	return bits, scopes
}

func finiteConstraintScopesInto(
	constraints distribution.BoundConstraints,
	mapper *distribution.NativeMapper,
	manifest *distribution.Manifest,
	target distribution.Target,
	bits uint8,
	dst []distributedtxn.IntentScope,
) ([]distributedtxn.IntentScope, bool) {
	if mapper == nil || len(constraints) < mapper.Arity() {
		return nil, false
	}
	count := 1
	for i := 0; i < mapper.Arity(); i++ {
		if constraints[i].Kind != distribution.DomainFinite || len(constraints[i].Values) == 0 ||
			count > distributedtxn.MaxIntentScopes/len(constraints[i].Values) {
			return nil, false
		}
		count *= len(constraints[i].Values)
	}
	var scopes []distributedtxn.IntentScope
	if cap(dst) >= count {
		scopes = dst[:0]
	} else {
		scopes = make([]distributedtxn.IntentScope, 0, count)
	}
	var values [distribution.KeyspaceWidth]distribution.Scalar
	var expand func(int) bool
	expand = func(ordinal int) bool {
		if ordinal == mapper.Arity() {
			point, err := mapper.PointFor(values[:mapper.Arity()])
			if err != nil {
				return false
			}
			scopes = appendOwnedPointScope(scopes, point, manifest, target, bits)
			return true
		}
		for i := range constraints[ordinal].Values {
			values[ordinal] = constraints[ordinal].Values[i]
			if !expand(ordinal + 1) {
				return false
			}
		}
		return true
	}
	if !expand(0) {
		return nil, false
	}
	return scopes, true
}

func appendOwnedPointScope(
	scopes []distributedtxn.IntentScope,
	point distribution.KeyspacePoint,
	manifest *distribution.Manifest,
	target distribution.Target,
	bits uint8,
) []distributedtxn.IntentScope {
	bucket, ok := distribution.VirtualBucketForPoint(point, bits)
	if !ok {
		return scopes
	}
	owner, ok := manifest.ResolveVirtualBucket(bucket, bits)
	if !ok || owner.Shard != target.Shard || owner.AllocationGeneration != target.AllocationGeneration {
		return scopes
	}
	start := uint32(bucket)
	return append(scopes, distributedtxn.IntentScope{Start: start, End: start + 1})
}

func wholeShardAccessScope(
	manifest *distribution.Manifest,
	target distribution.Target,
	bits uint8,
) (uint8, []distributedtxn.IntentScope) {
	return wholeShardAccessScopeInto(manifest, target, bits, nil)
}

func wholeShardAccessScopeInto(
	manifest *distribution.Manifest,
	target distribution.Target,
	bits uint8,
	dst []distributedtxn.IntentScope,
) (uint8, []distributedtxn.IntentScope) {
	if manifest == nil {
		return 0, nil
	}
	ordinal := -1
	if meta, ok := manifest.ShardMetadataAt(target.ManifestOrdinal); ok &&
		meta.ID == target.Shard && meta.AllocationGeneration == target.AllocationGeneration {
		ordinal = target.ManifestOrdinal
	} else {
		count := manifest.ShardCount()
		for i := 0; i < count; i++ {
			meta, ok := manifest.ShardMetadataAt(i)
			if ok && meta.ID == target.Shard &&
				meta.AllocationGeneration == target.AllocationGeneration {
				ordinal = i
				break
			}
		}
	}
	if ordinal < 0 {
		return 0, nil
	}
	interval, ok := manifest.ShardBucketInterval(ordinal, bits)
	if !ok {
		return 0, nil
	}
	if cap(dst) >= 1 {
		dst = dst[:1]
		dst[0] = distributedtxn.IntentScope{Start: interval.Start, End: interval.End}
		return bits, dst
	}
	return bits, []distributedtxn.IntentScope{{Start: interval.Start, End: interval.End}}
}

func coalesceIntentScopes(scopes []distributedtxn.IntentScope) []distributedtxn.IntentScope {
	if len(scopes) < 2 {
		return scopes
	}
	slices.SortFunc(scopes, func(a, b distributedtxn.IntentScope) int {
		if a.Start < b.Start {
			return -1
		}
		if a.Start > b.Start {
			return 1
		}
		if a.End < b.End {
			return -1
		}
		if a.End > b.End {
			return 1
		}
		return 0
	})
	write := 0
	for i := 1; i < len(scopes); i++ {
		if scopes[i].Start <= scopes[write].End {
			if scopes[i].End > scopes[write].End {
				scopes[write].End = scopes[i].End
			}
			continue
		}
		write++
		scopes[write] = scopes[i]
	}
	scopes = scopes[:write+1]
	if len(scopes) <= distributedtxn.MaxIntentScopes {
		return scopes
	}
	return coalesceIntentScopesToBound(scopes, distributedtxn.MaxIntentScopes)
}

type intentScopeGap struct {
	size  uint32
	index int
}

func intentScopeGapBetter(a, b intentScopeGap) bool {
	if a.size != b.size {
		return a.size > b.size
	}
	return a.index < b.index
}

// coalesceIntentScopesToBound compacts sorted, strictly disjoint intent scopes
// into exact maxScopes covering ranges by keeping the (maxScopes-1) largest
// inter-scope gaps open and bridging smaller gaps. The result is deterministic,
// remains within [scopes[0].Start, scopes[len-1].End), covers every input
// bucket, and performs zero heap allocations for maxScopes <= MaxIntentScopes.
func coalesceIntentScopesToBound(
	scopes []distributedtxn.IntentScope,
	maxScopes int,
) []distributedtxn.IntentScope {
	if len(scopes) <= maxScopes || maxScopes <= 0 {
		return scopes
	}
	if maxScopes == 1 {
		scopes[0].End = scopes[len(scopes)-1].End
		return scopes[:1]
	}
	keepGaps := maxScopes - 1
	var stackHeap [distributedtxn.MaxIntentScopes - 1]intentScopeGap
	var heap []intentScopeGap
	if keepGaps <= len(stackHeap) {
		heap = stackHeap[:keepGaps]
	} else {
		heap = make([]intentScopeGap, keepGaps)
	}
	siftDown := func(root int) {
		for {
			child := 2*root + 1
			if child >= keepGaps {
				return
			}
			if right := child + 1; right < keepGaps && intentScopeGapBetter(heap[child], heap[right]) {
				child = right
			}
			if !intentScopeGapBetter(heap[root], heap[child]) {
				return
			}
			heap[root], heap[child] = heap[child], heap[root]
			root = child
		}
	}
	for i := 0; i < keepGaps; i++ {
		heap[i] = intentScopeGap{
			size:  scopes[i+1].Start - scopes[i].End,
			index: i,
		}
	}
	for i := keepGaps/2 - 1; i >= 0; i-- {
		siftDown(i)
	}
	for i := keepGaps; i < len(scopes)-1; i++ {
		candidate := intentScopeGap{
			size:  scopes[i+1].Start - scopes[i].End,
			index: i,
		}
		if intentScopeGapBetter(candidate, heap[0]) {
			heap[0] = candidate
			siftDown(0)
		}
	}
	slices.SortFunc(heap, func(a, b intentScopeGap) int {
		if a.index < b.index {
			return -1
		}
		if a.index > b.index {
			return 1
		}
		return 0
	})
	start := scopes[0].Start
	out := 0
	for _, split := range heap {
		end := scopes[split.index].End
		nextStart := scopes[split.index+1].Start
		scopes[out] = distributedtxn.IntentScope{Start: start, End: end}
		out++
		start = nextStart
	}
	scopes[out] = distributedtxn.IntentScope{Start: start, End: scopes[len(scopes)-1].End}
	return scopes[:out+1]
}
