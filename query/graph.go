package query

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"

	"github.com/thesyncim/vibedb/internal/graphwalk"
)

// ErrUnknownGraph reports that a graph name is absent from the bound catalog.
var ErrUnknownGraph = errors.New("unknown graph")

// ReferencesGraph reports whether a scalar query names a graph matched by
// the caller. Names are checked as literals when the program is compiled.
// Resolve them again at execution because session bindings can change.
func (s *Statement) ReferencesGraph(match func(string) bool) bool {
	r := s.scalarStatement()
	if r == nil || r.extState == nil {
		return false
	}
	for i := range r.nodes {
		n := &r.nodes[i]
		if n.kind != statementScalarFunc {
			continue
		}
		switch n.funcName {
		case "graph_cost", "graph_edges", "graph_path":
		case "graph_node_count":
			if len(n.funcArgs) != 1 {
				continue
			}
		case "graph_distance", "graph_reachable":
			if len(n.funcArgs) != 3 {
				continue
			}
		default:
			continue
		}
		if match(r.nodes[n.funcArgs[0]].operand.Text) {
			return true
		}
	}
	return false
}

// GraphReader is implemented by graph.DistanceReader. Providers must be safe
// for concurrent reads and keep the same generation for the entire query.
type GraphReader interface {
	NodeCount() uint32
	Distance(context.Context, uint32, uint32) (uint32, bool, error)
}

// GraphCatalog resolves a literal name within the current session. A returned
// reader must stay pinned until this statement finishes.
type GraphCatalog interface {
	LookupGraph(context.Context, string) (GraphReader, error)
}

// NamedGraph grants access to one immutable graph by name and as the default.
// Use it with BindGraph or GraphForSession on the serving side.
type NamedGraph struct {
	Name string
	GraphReader
}

func (g NamedGraph) LookupGraph(_ context.Context, name string) (GraphReader, error) {
	if name == g.Name {
		return g.GraphReader, nil
	}
	return nil, nil
}

// GraphBinding borrows a reader and the current statement context.
type GraphBinding struct {
	Reader  GraphReader
	Catalog GraphCatalog
	Context context.Context
}

func (r *statementScalar) graphValue(name string, args []int32, arena *[]byte, intermediate *intermediateBudget, charge *int64) (statementScalarValue, error) {
	route := name == "graph_edges" || name == "graph_path" || name == "graph_cost"
	want := 2
	if route {
		want = len(args) - 1
	}
	if name == "graph_node_count" {
		want = 0
	}
	if len(args) != want && len(args) != want+1 {
		return statementScalarValue{}, fmt.Errorf("%w: %s requires %d arguments", ErrScalarType, name, want)
	}
	var g *GraphBinding
	if r.extState != nil {
		g = r.extState.graph
	}
	if g == nil || g.Context == nil {
		return statementScalarValue{}, fmt.Errorf("%w: %s requires a bound graph", ErrScalarType, name)
	}
	reader := g.Reader
	if len(args) == want+1 {
		graphName, err := requireStringArg(name, r.values[args[0]])
		if err != nil {
			return statementScalarValue{}, err
		}
		args = args[1:]
		reader = nil
		if g.Catalog != nil {
			reader, err = g.Catalog.LookupGraph(g.Context, graphName)
		}
		if err == nil && reader == nil {
			if catalog, ok := g.Reader.(GraphCatalog); ok {
				reader, err = catalog.LookupGraph(g.Context, graphName)
			}
		}
		if err != nil {
			return statementScalarValue{}, err
		}
		if reader == nil {
			return statementScalarValue{}, fmt.Errorf("%w: %w %q", ErrScalarType, ErrUnknownGraph, graphName)
		}
	}
	if reader == nil {
		return statementScalarValue{}, fmt.Errorf("%w: %s requires a bound graph", ErrScalarType, name)
	}
	if want == 0 {
		var count uint32
		if live, ok := reader.(interface {
			NodeCountContext(context.Context) (uint32, error)
		}); ok {
			var err error
			count, err = live.NodeCountContext(g.Context)
			if err != nil {
				return statementScalarValue{}, err
			}
		} else {
			count = reader.NodeCount()
		}
		v := arenaIntScalar(arena, int64(count))
		return statementScalarValue{value: v, cell: cellFromScalar(v), exact: true}, nil
	}
	var ids [2]uint32
	for i, j := range args[:2] {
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
	if route {
		live, ok := reader.(interface {
			RouteEdge(int) int64
			Route(context.Context, graphwalk.Route) ([]uint32, int64, bool, error)
		})
		if !ok {
			return statementScalarValue{}, fmt.Errorf("%w: %s requires a live table graph", ErrScalarType, name)
		}
		q := graphwalk.Route{Edges: r.extState.graphEdges, Src: ids[0], Dst: ids[1]}
		opts := args[2:]
		if len(opts)%2 != 0 {
			q.Weight = r.nodes[opts[0]].operand.Text
			opts = opts[1:]
		}
		if len(opts) == 2 {
			q.Filter = r.nodes[opts[0]].operand.Text
			v := r.values[opts[1]]
			if v.isNull() {
				return nullScalarValue(), nil
			}
			value, err := requireStringArg(name, v)
			if err != nil {
				return statementScalarValue{}, err
			}
			q.Value = value
		}
		path, cost, found, err := live.Route(g.Context, q)
		if err != nil {
			return statementScalarValue{}, err
		}
		if !found {
			return nullScalarValue(), nil
		}
		if name == "graph_cost" {
			v := arenaIntScalar(arena, cost)
			return statementScalarValue{value: v, cell: cellFromScalar(v), exact: true}, nil
		}
		width := int64(11)
		if name == "graph_edges" {
			width = 21
		}
		if err := reserveScalarArena(intermediate, charge, arena, width*int64(len(path))+1, "graph path"); err != nil {
			return statementScalarValue{}, err
		}
		start := len(*arena)
		*arena = append(*arena, '[')
		if name == "graph_edges" {
			for i := 1; i < len(path); i++ {
				if i > 1 {
					*arena = append(*arena, ',')
				}
				*arena = strconv.AppendInt(*arena, live.RouteEdge(i), 10)
			}
		} else {
			for i, id := range path {
				if i > 0 {
					*arena = append(*arena, ',')
				}
				*arena = strconv.AppendUint(*arena, uint64(id), 10)
			}
		}
		*arena = append(*arena, ']')
		return arenaJSONValue(arena, start), nil
	}
	d, ok, err := reader.Distance(g.Context, ids[0], ids[1])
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
