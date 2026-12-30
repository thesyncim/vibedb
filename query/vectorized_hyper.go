package query

import "github.com/thesyncim/vibekit/hyperexec"

const (
	defaultContinuationQueueCap = 64
	hyperDefaultRadixThreshold  = hyperexec.DefaultRadixThreshold
)

var (
	ErrHyperInputMismatch = hyperexec.ErrHyperInputMismatch
	ErrHyperRowIDOverflow = hyperexec.ErrHyperRowIDOverflow
)

type (
	CooperativeYield  = hyperexec.CooperativeYield
	ContinuationQueue = hyperexec.ContinuationQueue
	HyperConfig       = hyperexec.HyperConfig
	HyperAggGroup     = hyperexec.HyperAggGroup
	HyperAggArena     = hyperexec.HyperAggArena
	HyperJoinResult   = hyperexec.HyperJoinResult
	HyperJoinArena    = hyperexec.HyperJoinArena
)

func HyperExecAgg(arena *HyperAggArena, keys, vals []int64, cfg HyperConfig) ([]HyperAggGroup, error) {
	return hyperexec.HyperExecAgg(arena, keys, vals, cfg)
}

func HyperExecJoin(
	arena *HyperJoinArena,
	leftKeys []int64,
	leftRowIDs []uint32,
	rightKeys []int64,
	rightRowIDs []uint32,
	cfg HyperConfig,
) (HyperJoinResult, error) {
	return hyperexec.HyperExecJoin(arena, leftKeys, leftRowIDs, rightKeys, rightRowIDs, cfg)
}
