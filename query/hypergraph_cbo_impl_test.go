package query

import "github.com/thesyncim/vibedb-ext/planner"

const (
	HyperMaxRelations    = planner.HyperMaxRelations
	DefaultHyperMaxPairs = planner.DefaultHyperMaxPairs
)

type (
	HyperEdgeKind     = planner.HyperEdgeKind
	HyperStrategy     = planner.HyperStrategy
	HyperTopology     = planner.HyperTopology
	HyperRelation     = planner.HyperRelation
	HyperEdge         = planner.HyperEdge
	HyperFD           = planner.HyperFD
	HyperGraph        = planner.HyperGraph
	HyperPlanNode     = planner.HyperPlanNode
	HyperPlan         = planner.HyperPlan
	HyperDPhypScratch = planner.HyperDPhypScratch
)

const (
	HyperInner     = planner.HyperInner
	HyperSemi      = planner.HyperSemi
	HyperAnti      = planner.HyperAnti
	HyperLeftOuter = planner.HyperLeftOuter
	HyperFullOuter = planner.HyperFullOuter

	HyperStrategyScan           = planner.HyperStrategyScan
	HyperStrategyBinaryHashJoin = planner.HyperStrategyBinaryHashJoin
	HyperStrategyYannakakis     = planner.HyperStrategyYannakakis
	HyperStrategyWCOJ           = planner.HyperStrategyWCOJ

	HyperTopoSingle    = planner.HyperTopoSingle
	HyperTopoChain     = planner.HyperTopoChain
	HyperTopoStar      = planner.HyperTopoStar
	HyperTopoSnowflake = planner.HyperTopoSnowflake
	HyperTopoCycle     = planner.HyperTopoCycle
	HyperTopoTriangle  = planner.HyperTopoTriangle
	HyperTopoClique    = planner.HyperTopoClique
	HyperTopoBowtie    = planner.HyperTopoBowtie
	HyperTopoGeneral   = planner.HyperTopoGeneral
)

var (
	ErrHyperTooManyRelations = planner.ErrHyperTooManyRelations
	ErrHyperEmptyGraph       = planner.ErrHyperEmptyGraph
	ErrHyperInvalidEdge      = planner.ErrHyperInvalidEdge
	ErrHyperDisconnected     = planner.ErrHyperDisconnected
)

func NewHyperDPhypScratch(initialBuckets int) *HyperDPhypScratch {
	return planner.NewHyperDPhypScratch(initialBuckets)
}

func OptimizeHypergraph(g *HyperGraph, sc *HyperDPhypScratch) (HyperPlan, error) {
	return planner.OptimizeHypergraph(g, sc)
}
