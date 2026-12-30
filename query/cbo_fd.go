package query

import (
	"github.com/thesyncim/vibecodec/vdf1"
	"github.com/thesyncim/vibedb-ext/cbo"
	"github.com/thesyncim/vibedb/pkg/storeio"
)

// FDCarryMode describes how an eliminated dependent GROUP BY column obtains its value.
type FDCarryMode = cbo.FDCarryMode

const (
	FDCarryNone       = cbo.FDCarryNone
	FDCarryFirstValue = cbo.FDCarryFirstValue
	FDCarryVFD1Map    = cbo.FDCarryVFD1Map
	FDCarryFKLookup   = cbo.FDCarryFKLookup
)

// FDEdge records a functional dependency DetColID -> DepColID within TableID.
type FDEdge = cbo.FDEdge

// FKConstraint describes a foreign key Child.fk -> Parent.pk.
type FKConstraint = cbo.FKConstraint

// FDGraph stores verified functional dependencies and FK constraints for
// algebraic query rewriting (GROUP BY reduction, VFD1 predicate pushdown, and
// redundant FK join elimination).
type FDGraph = cbo.FDGraph

// DependentCarry records a column eliminated from GROUP BY because it is
// functionally determined by a surviving determinant key.
type DependentCarry = cbo.DependentCarry

// GroupByRewriteResult holds the minimal GROUP BY keys and carried dependent columns.
type GroupByRewriteResult = cbo.GroupByRewriteResult

// FDPushStatus reports the outcome of pushing WHERE B = const onto A via VFD1.
type FDPushStatus = cbo.FDPushStatus

const (
	FDPushNone           = cbo.FDPushNone
	FDPushExact          = cbo.FDPushExact
	FDPushEmpty          = cbo.FDPushEmpty
	FDPushWithExceptions = cbo.FDPushWithExceptions
)

// FDPredPushResult captures a rewritten predicate on determinant A's dictionary
// IDs (and optional zero-decode VRP1 bitmap when evalBitmap is true).
type FDPredPushResult = cbo.FDPredPushResult

// PushEqPredicateViaVFD1 pushes WHERE colB = target onto determinant colA's
// dictionary IDs using VFD1 without decoding colB.
func PushEqPredicateViaVFD1(
	vfd *vdf1.View,
	dictA *storeio.DictBSIView,
	detColID, depColID uint32,
	target []byte,
	mask *storeio.RoaringView,
	evalBitmap bool,
	sc *SOTACBOScratch,
) (FDPredPushResult, error) {
	return cbo.PushEqPredicateViaVFD1(vfd, dictA, detColID, depColID, target, mask, evalBitmap, sc)
}

// FKColumnRef identifies a projected or referenced column belonging to TableID.
type FKColumnRef = cbo.FKColumnRef

// JoinType identifies join null-preservation semantics for FK join elimination.
type JoinType = cbo.JoinType

const (
	JoinTypeInner = cbo.JoinTypeInner
	JoinTypeLeft  = cbo.JoinTypeLeft
)

// EliminatedJoin records one redundant FK parent join removed from the plan.
type EliminatedJoin = cbo.EliminatedJoin

// JoinEliminationResult holds the compacted CBOJoinOrderInput and elimination log.
type JoinEliminationResult = cbo.JoinEliminationResult

// EliminateRedundantFKJoins iteratively removes leaf FK parent tables whose join
// is provably multiplicity-preserving and whose projected columns are either the
// PK (rewritten to child FK) or functionally determined within the child table.
func EliminateRedundantFKJoins(
	in CBOJoinOrderInput,
	joinType JoinType,
	projected []FKColumnRef,
	g *FDGraph,
	sc *SOTACBOScratch,
) JoinEliminationResult {
	return cbo.EliminateRedundantFKJoins(in, joinType, projected, g, sc)
}
