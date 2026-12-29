package query

import "github.com/thesyncim/vibedb-ext/planner"

const DefaultLEOCapacity = planner.DefaultLEOCapacity

type (
	LEOKey            = planner.LEOKey
	LEOConfig         = planner.LEOConfig
	LEOFeedbackResult = planner.LEOFeedbackResult
	LEOStats          = planner.LEOStats
	LEOFeedbackTable  = planner.LEOFeedbackTable
)

func MakeLEOKey(tableID, colMask, predShape, joinGraphHash uint64) LEOKey {
	return planner.MakeLEOKey(tableID, colMask, predShape, joinGraphHash)
}

func HashLEOKey(k LEOKey) uint64 { return planner.HashLEOKey(k) }

func BuildLEOJoinGraphHash(tableIDs, edgeHashes []uint64) uint64 {
	return planner.BuildLEOJoinGraphHash(tableIDs, edgeHashes)
}

func DefaultLEOConfig() LEOConfig { return planner.DefaultLEOConfig() }

func NewLEOFeedbackTable(cfg LEOConfig) *LEOFeedbackTable {
	return planner.NewLEOFeedbackTable(cfg)
}

// BuildLEOPredShape computes an order-independent (colMask, predShape) pair
// from preds with zero heap allocations.
func BuildLEOPredShape(preds []CBOPredicate) (colMask, predShape uint64) {
	var sum, xorVal uint64
	mixProd := uint64(1)
	for i := range preds {
		p := &preds[i]
		if p.ColID < 64 {
			colMask |= uint64(1) << p.ColID
		}
		term := planner.MixLEO64((uint64(p.ColID) << 8) | uint64(p.Op))
		sum += term
		xorVal ^= term
		mixProd *= term | 1
	}
	predShape = planner.MixLEO64(sum ^ (xorVal * 0x9e3779b97f4a7c15) ^ mixProd ^ uint64(len(preds)))
	return colMask, predShape
}
