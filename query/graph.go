package query

import (
	"context"
	"fmt"
	"math"
)

// GraphReader is implemented by graph.DistanceReader. Providers must be safe
// for concurrent reads and keep the same generation for the entire query.
type GraphReader interface {
	NodeCount() uint32
	Distance(context.Context, uint32, uint32) (uint32, bool, error)
}

// GraphBinding borrows a reader and the current statement context.
type GraphBinding struct {
	Reader  GraphReader
	Context context.Context
}

func (r *statementScalar) graphValue(name string, args []int32, arena *[]byte) (statementScalarValue, error) {
	want := 2
	if name == "graph_node_count" {
		want = 0
	}
	if len(args) != want {
		return statementScalarValue{}, fmt.Errorf("%w: %s requires %d arguments", ErrScalarType, name, want)
	}
	var g *GraphBinding
	if r.extState != nil {
		g = r.extState.graph
	}
	if g == nil || g.Reader == nil || g.Context == nil {
		return statementScalarValue{}, fmt.Errorf("%w: %s requires a bound graph", ErrScalarType, name)
	}
	if want == 0 {
		v := arenaIntScalar(arena, int64(g.Reader.NodeCount()))
		return statementScalarValue{value: v, cell: cellFromScalar(v), exact: true}, nil
	}
	var ids [2]uint32
	for i, j := range args {
		v := r.values[j]
		if v.isNull() {
			return nullScalarValue(), nil
		}
		n, err := requireInt64Arg(name, v)
		if err != nil {
			return statementScalarValue{}, err
		}
		if n < 0 || n > math.MaxUint32 {
			return statementScalarValue{}, fmt.Errorf("%w: graph node ID outside uint32", ErrScalarNumericRange)
		}
		ids[i] = uint32(n)
	}
	d, ok, err := g.Reader.Distance(g.Context, ids[0], ids[1])
	if err != nil {
		return statementScalarValue{}, err
	}
	if name == "graph_reachable" {
		return statementScalarValue{value: scalar{kind: kindBool, bval: ok}}, nil
	}
	if !ok {
		return nullScalarValue(), nil
	}
	v := arenaIntScalar(arena, int64(d))
	return statementScalarValue{value: v, cell: cellFromScalar(v), exact: true}, nil
}
