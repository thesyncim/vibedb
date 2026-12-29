package query

import "github.com/thesyncim/vibekit/hyperexec"

type (
	HyperAggGroup = hyperexec.HyperAggGroup
	HyperAggArena = hyperexec.HyperAggArena
)

func HyperExecAgg(arena *HyperAggArena, keys, vals []int64, cfg HyperConfig) ([]HyperAggGroup, error) {
	return hyperexec.HyperExecAgg(arena, keys, vals, cfg)
}
