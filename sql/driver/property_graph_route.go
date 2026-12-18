package driver

import (
	"bytes"
	"context"
	"errors"
	"math"
	"strconv"

	"github.com/thesyncim/vibedb/internal/graphwalk"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibejson/x/jsoncmp"
)

var errGraphProjection = errors.New("vibedb: graph weight must be a required integer column and filter a required text column")
var errGraphWeight = errors.New("vibedb: graph weights must be nonnegative int64 values")

// GraphProjection resolves SQL column names against the pinned edge schema.
// Shards independently validate the resulting ordinals before reading rows.
func GraphProjection(schema *store.Schema, q graphwalk.Route, edgeKey string) (graphwalk.Projection, error) {
	var p graphwalk.Projection
	if q.Edges {
		i, ok := schema.FieldOrdinal(edgeKey)
		if !ok || i >= math.MaxUint16 {
			return p, errGraphEdgeID
		}
		p.Edge = uint16(i + 1)
		if !validProjection(schema, p) {
			return p, errGraphEdgeID
		}
	}
	if q.Weight == "" && q.Filter == "" {
		return p, nil
	}
	for i := 0; i < math.MaxUint16; i++ {
		f, ok := schema.FieldAt(i)
		if !ok {
			break
		}
		if len(f.Path) < 2 || f.Path[0] != '/' {
			continue
		}
		if f.Path[1:] == q.Weight {
			p.Weight = uint16(i + 1)
		}
		if f.Path[1:] == q.Filter {
			p.Filter = uint16(i + 1)
		}
	}
	if q.Weight != "" && p.Weight == 0 || q.Filter != "" && p.Filter == 0 || !validProjection(schema, p) {
		return p, errGraphProjection
	}
	p.Value = byteview.Bytes(q.Value)
	return p, nil
}

func validProjection(s *store.Schema, p graphwalk.Projection) bool {
	if p.Edge != 0 {
		f, ok := s.FieldAt(int(p.Edge) - 1)
		if !ok || f.Types != store.SchemaInteger {
			return false
		}
	}
	if p.Weight != 0 {
		f, ok := s.FieldAt(int(p.Weight) - 1)
		if !ok || !f.Required || f.Types != store.SchemaInteger {
			return false
		}
	}
	if p.Filter != 0 {
		f, ok := s.FieldAt(int(p.Filter) - 1)
		if !ok || !f.Required || f.Types != store.SchemaString {
			return false
		}
	}
	return true
}

func projectEdge(s *store.Schema, p graphwalk.Projection, doc []byte) (uint64, bool, error) {
	if p.Filter != 0 {
		raw, ok, err := s.RawField(int(p.Filter)-1, doc)
		if err != nil {
			return 0, false, err
		}
		if !ok {
			return 0, false, errGraphProjection
		}
		if len(raw) < 2 {
			return 0, false, errGraphProjection
		}
		// Equal encoded lengths can match only without JSON escapes.
		if len(raw) == len(p.Value)+2 && bytes.IndexByte(raw, '\\') < 0 {
			if !bytes.Equal(raw[1:len(raw)-1], p.Value) {
				return 0, false, nil
			}
		} else if !jsoncmp.RawStringEqualString(raw, document.TapeFlagEscaped, byteview.String(p.Value)) {
			return 0, false, nil
		}
	}
	if p.Weight == 0 {
		return 1, true, nil
	}
	raw, ok, err := s.RawField(int(p.Weight)-1, doc)
	if err != nil {
		return 0, false, err
	}
	n, err := strconv.ParseUint(byteview.String(raw), 10, 63)
	if !ok || err != nil {
		return 0, false, errGraphWeight
	}
	return n, true, nil
}

func (w *graphWalk) Endpoints(_ context.Context, a, b uint32) (bool, error) {
	ok, err := w.contains(a)
	if !ok || err != nil || a == b {
		return ok, err
	}
	return w.contains(b)
}

func (w *graphWalk) ExpandRoute(_ context.Context, id uint32) error { return w.expand(id) }

func (w *graphWalk) Route(ctx context.Context, q graphwalk.Route) ([]uint32, int64, bool, error) {
	p, err := GraphProjection(w.schema, q, w.edgeKey)
	if err != nil {
		return nil, 0, false, err
	}
	if err = w.checkIndexBudget(); err != nil {
		return nil, 0, false, err
	}
	w.ctx, w.probes, w.projection, w.routing = ctx, 0, p, true
	defer func() { w.routing = false; w.projection = graphwalk.Projection{} }()
	return w.Frontier.Search(ctx, w, q)
}

var errGraphEdgeID = errors.New("vibedb: graph_edges requires a signed integer edge primary key")

func graphEdgeID(schema *store.Schema, col uint16, doc []byte) (int64, error) {
	if col == 0 {
		return 0, nil
	}
	raw, ok, err := schema.RawField(int(col)-1, doc)
	if err != nil {
		return 0, err
	}
	id, err := strconv.ParseInt(byteview.String(raw), 10, 64)
	if err != nil || !ok {
		return 0, errGraphEdgeID
	}
	return id, nil
}
