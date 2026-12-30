//go:build !noext

package query

import (
	"fmt"

	"github.com/thesyncim/vibedb-ext/extops"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

// evalTrgmSimilarityOp evaluates PostgreSQL pg_trgm's `%` operator
// (`a % b` -> `similarity(a, b) >= pg_trgm.similarity_threshold`) at 0 allocs/op
// via vibedb-ext/extops.TrgmOps.
func (r *statementScalar) evalTrgmSimilarityOp(left, right statementScalarValue) (statementScalarValue, error) {
	st := r.ensureExtState()
	threshold := extops.DefaultTrgmSimilarityThreshold
	if st.trgmThresholdSet {
		threshold = st.trgmThreshold
	}
	st.trgmOps.SetThreshold(threshold)
	return statementScalarValue{Value: toSScalar(scalar{kind: kindBool, bval: st.trgmOps.Matches(left.Value.SVal, right.Value.SVal)})}, nil
}

func (r *statementScalar) evalTrgmDistanceOp(aBytes, bBytes []byte, arena *[]byte) (statementScalarValue, error) {
	st := r.ensureExtState()
	dist := st.trgmOps.Distance(aBytes, bBytes)
	return statementScalarValue{Value: arenaFloatScalar(arena, dist)}, nil
}

// evalSparseVectorBinaryOp evaluates pgvector sparsevec infix operators
// (<#>, <=>, <->) via vibedb-ext/extops.SparseVecOps at 0 B/op, 0 allocs/op.
func (r *statementScalar) evalSparseVectorBinaryOp(
	op sqlast.ScalarOp,
	aBytes, bBytes []byte,
	arena *[]byte,
) (statementScalarValue, error) {
	var vop extops.VectorOp
	switch op {
	case sqlast.ScalarVecInnerProduct:
		vop = extops.VectorOpInnerProduct
	case sqlast.ScalarVecCosineDist:
		vop = extops.VectorOpCosineDist
	case sqlast.ScalarVecL2Dist:
		vop = extops.VectorOpL2Dist
	default:
		return statementScalarValue{}, fmt.Errorf("query: invalid sparsevec binary op %d", op)
	}
	st := r.ensureExtState()
	f, valid, err := st.sparseOps.EvalBinaryOp(vop, aBytes, bBytes)
	if err != nil {
		return statementScalarValue{}, err
	}
	if !valid {
		return nullScalarValue(), nil
	}
	return statementScalarValue{Value: arenaFloatScalar(arena, f)}, nil
}
