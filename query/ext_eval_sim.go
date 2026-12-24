//go:build !noext

package query

import (
	"fmt"
	"math"

	"github.com/thesyncim/vibedb/internal/sparsevec"
	"github.com/thesyncim/vibedb/internal/trgm"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson/x/byteview"
)

type trgmEvalScratch = *trgm.WordScratch

type sparseEvalScratch struct {
	a sparsevec.SparseVec
	b sparsevec.SparseVec
}

// evalTrgmSimilarityOp evaluates PostgreSQL pg_trgm's `%` operator
// (`a % b` -> `similarity(a, b) >= pg_trgm.similarity_threshold`) at 0 allocs/op
// via internal/trgm.TextSimilarity.
func (r *statementScalar) evalTrgmSimilarityOp(left, right statementScalarValue) (statementScalarValue, error) {
	st := r.ensureExtState()
	if st.trgmScratch == nil {
		st.trgmScratch = &trgm.WordScratch{}
	}
	threshold := float32(0.3)
	if st.trgmThresholdSet {
		threshold = st.trgmThreshold
	}
	sim := trgm.TextSimilarity(left.value.sval, right.value.sval, trgm.ExtractOptions{}, st.trgmScratch)
	return statementScalarValue{value: scalar{kind: kindBool, bval: sim >= threshold}}, nil
}

func (r *statementScalar) evalTrgmDistanceOp(aBytes, bBytes []byte, arena *[]byte) (statementScalarValue, error) {
	st := r.ensureExtState()
	if st.trgmScratch == nil {
		st.trgmScratch = &trgm.WordScratch{}
	}
	sim := trgm.TextSimilarity(byteview.String(aBytes), byteview.String(bBytes), trgm.ExtractOptions{}, st.trgmScratch)
	dist := 1.0 - float64(sim)
	return statementScalarValue{value: arenaFloatScalar(arena, dist)}, nil
}

// evalSparseVectorBinaryOp evaluates pgvector sparsevec infix operators
// (<#>, <=>, <->) directly via internal/sparsevec at 0 B/op, 0 allocs/op.
func (r *statementScalar) evalSparseVectorBinaryOp(
	op sqlast.ScalarOp,
	aBytes, bBytes []byte,
	arena *[]byte,
) (statementScalarValue, error) {
	st := r.ensureExtState()
	if st.sparse == nil {
		st.sparse = &sparseEvalScratch{}
	}
	if err := sparsevec.ParseBytesInto(&st.sparse.a, aBytes); err != nil {
		return statementScalarValue{}, err
	}
	if err := sparsevec.ParseBytesInto(&st.sparse.b, bBytes); err != nil {
		return statementScalarValue{}, err
	}
	var dist float32
	switch op {
	case sqlast.ScalarVecInnerProduct:
		dist = sparsevec.NegativeInnerProduct(st.sparse.a, st.sparse.b)
	case sqlast.ScalarVecCosineDist:
		dist = sparsevec.CosineDistance(st.sparse.a, st.sparse.b)
	case sqlast.ScalarVecL2Dist:
		dist = sparsevec.L2Distance(st.sparse.a, st.sparse.b)
	default:
		return statementScalarValue{}, fmt.Errorf("query: invalid sparsevec binary op %d", op)
	}
	f := float64(dist)
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return nullScalarValue(), nil
	}
	return statementScalarValue{value: arenaFloatScalar(arena, f)}, nil
}
