//go:build noext

package query

import (
	"errors"

	sqlast "github.com/thesyncim/vibedb/sql"
)

type trgmEvalScratch struct{}
type sparseEvalScratch struct{}

func (r *statementScalar) evalTrgmSimilarityOp(_, _ statementScalarValue) (statementScalarValue, error) {
	return statementScalarValue{}, errors.New("query: pg_trgm is disabled in noext builds")
}

func (r *statementScalar) evalTrgmDistanceOp(_, _ []byte, _ *[]byte) (statementScalarValue, error) {
	return statementScalarValue{}, errors.New("query: pg_trgm is disabled in noext builds")
}

func (r *statementScalar) evalSparseVectorBinaryOp(
	_ sqlast.ScalarOp, _, _ []byte, _ *[]byte,
) (statementScalarValue, error) {
	return statementScalarValue{}, errors.New("query: sparsevec is disabled in noext builds")
}
