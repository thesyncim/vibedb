package query

import "github.com/thesyncim/vibekit/hyperexec"

type (
	HyperJoinResult = hyperexec.HyperJoinResult
	HyperJoinArena  = hyperexec.HyperJoinArena
)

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
