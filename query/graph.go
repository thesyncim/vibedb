package query

import (
	"context"
	"errors"
	"fmt"
	"math"

	"github.com/thesyncim/vibedb-ext/graphfn"
	"github.com/thesyncim/vibedb-ext/sqlscalar"
	"github.com/thesyncim/vibegraph/graphwalk"
)

// ErrUnknownGraph reports that a graph name is absent from the bound catalog.
var ErrUnknownGraph = graphfn.ErrUnknownGraph

// ReferencesGraph reports whether a scalar query names a graph matched by the caller.
func (s *Statement) ReferencesGraph(match func(string) bool) bool {
	r := s.scalarStatement()
	if r == nil || r.extState == nil {
		return false
	}
	for i := range r.state.Nodes {
		n := &r.state.Nodes[i]
		if n.Kind != statementScalarFunc {
			continue
		}
		switch n.FuncName {
		case "graph_cost", "graph_edges", "graph_path":
		case "graph_node_count":
			if len(n.FuncArgs) != 1 {
				continue
			}
		case "graph_distance", "graph_reachable":
			if len(n.FuncArgs) != 3 {
				continue
			}
		default:
			continue
		}
		if match(r.state.Nodes[n.FuncArgs[0]].Operand.Text) {
			return true
		}
	}
	return false
}

// GraphReader is implemented by graph.DistanceReader.
type GraphReader = graphfn.Reader

// GraphCatalog resolves a literal name within the current session.
type GraphCatalog interface {
	LookupGraph(context.Context, string) (GraphReader, error)
}

// NamedGraph grants access to one immutable graph by name and as the default.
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

type liveRouteAdapter struct {
	live interface {
		GraphReader
		RouteEdge(int) int64
		Route(context.Context, graphwalk.Route) ([]uint32, int64, bool, error)
	}
}

func (a liveRouteAdapter) NodeCount() uint32 { return a.live.NodeCount() }
func (a liveRouteAdapter) Distance(ctx context.Context, s, d uint32) (uint32, bool, error) {
	return a.live.Distance(ctx, s, d)
}
func (a liveRouteAdapter) RouteEdge(i int) int64 { return a.live.RouteEdge(i) }
func (a liveRouteAdapter) Route(ctx context.Context, q graphfn.Route) ([]uint32, int64, bool, error) {
	return a.live.Route(ctx, graphwalk.Route{
		Src: q.Src, Dst: q.Dst, Edges: q.Edges,
		Weight: q.Weight, Filter: q.Filter, Value: q.Value,
	})
}

func mapGraphErr(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, graphfn.ErrGraphType) {
		return fmt.Errorf("%w: %v", ErrScalarType, err)
	}
	return err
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
	binding := &graphfn.Binding{Reader: g.Reader, Catalog: g.Catalog, Context: g.Context}
	var graphName string
	named := len(args) == want+1
	if named {
		var err error
		graphName, err = requireStringArg(name, r.state.Values[args[0]])
		if err != nil {
			return statementScalarValue{}, err
		}
		args = args[1:]
	}
	reader, err := binding.Resolve(name, graphName, named)
	if err != nil {
		return statementScalarValue{}, mapGraphErr(err)
	}
	if want == 0 {
		count, err := graphfn.NodeCount(g.Context, reader)
		if err != nil {
			return statementScalarValue{}, err
		}
		v := arenaIntScalar(arena, int64(count))
		return statementScalarValue{Value: v, Cell: sqlscalar.CellFromScalar(v), Exact: true}, nil
	}
	var ids [2]uint32
	for i, j := range args[:2] {
		v := r.state.Values[j]
		if v.Value.Kind == kindNull {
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
			GraphReader
			RouteEdge(int) int64
			Route(context.Context, graphwalk.Route) ([]uint32, int64, bool, error)
		})
		if !ok {
			return statementScalarValue{}, fmt.Errorf("%w: %s requires a live table graph", ErrScalarType, name)
		}
		q := graphfn.Route{Edges: r.extState.graphEdges, Src: ids[0], Dst: ids[1]}
		opts := args[2:]
		if len(opts)%2 != 0 {
			q.Weight = r.state.Nodes[opts[0]].Operand.Text
			opts = opts[1:]
		}
		if len(opts) == 2 {
			q.Filter = r.state.Nodes[opts[0]].Operand.Text
			v := r.state.Values[opts[1]]
			if v.Value.Kind == kindNull {
				return nullScalarValue(), nil
			}
			value, err := requireStringArg(name, v)
			if err != nil {
				return statementScalarValue{}, err
			}
			q.Value = value
		}
		start := len(*arena)
		out, cost, found, err := graphfn.AppendRouteJSON(
			g.Context, liveRouteAdapter{live: live}, name, q, *arena,
			func(need int64) error { return intermediate.reserveScalarArena(charge, arena, need, "graph path") },
		)
		if err != nil {
			return statementScalarValue{}, mapGraphErr(err)
		}
		if !found {
			return nullScalarValue(), nil
		}
		if name == "graph_cost" {
			v := arenaIntScalar(arena, cost)
			return statementScalarValue{Value: v, Cell: sqlscalar.CellFromScalar(v), Exact: true}, nil
		}
		*arena = out
		return arenaJSONValue(arena, start), nil
	}
	d, ok, err := reader.Distance(g.Context, ids[0], ids[1])
	if err != nil {
		return statementScalarValue{}, err
	}
	if name == "graph_reachable" {
		return statementScalarValue{Value: sqlscalar.Scalar{Kind: kindBool, BVal: ok}}, nil
	}
	if !ok {
		return nullScalarValue(), nil
	}
	v := arenaIntScalar(arena, int64(d))
	return statementScalarValue{Value: v, Cell: sqlscalar.CellFromScalar(v), Exact: true}, nil
}
