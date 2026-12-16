package graph

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"slices"
	"testing"
)

func fullRoutes(t testing.TB, v Analyzer, remote bool) *DistributedTraversal {
	t.Helper()
	var routes []TraversalRoute
	for i := range 3 {
		shard, err := NewViewTraversalShard(v, NodeID(i*int(v.NodeCount())/3), NodeID((i+1)*int(v.NodeCount())/3))
		if err != nil {
			t.Fatal(err)
		}
		routes = append(routes, TraversalRoute{shard.Range(), shard})
	}
	d, err := NewDistributedTraversal(v.Generation(), v.NodeCount(), routes)
	if err != nil {
		t.Fatal(err)
	}
	if remote {
		tcpTraversal(t, d)
	}
	return d
}

func TestPagedAnalyzer(t *testing.T) {
	f := buildAnalyzerFixture(t, 381, 95, 866)
	ctx := t.Context()
	var push PushPPRScratch
	var walk WalkScratch
	var signed SignedScratch
	var intersect IntersectScratch
	var read ReadScratch
	for _, a := range f.analyzers() {
		v := a.a
		d := fullRoutes(t, v, true)
		if d.NodeCount() != v.NodeCount() || d.Generation() != v.Generation() {
			t.Fatal(a.name)
		}
		n, err := d.EdgeCount(ctx, &read)
		if err != nil || n != v.EdgeCount() {
			t.Fatal(n, err)
		}
		for _, u := range []NodeID{0, 7, 44, 80, NodeID(v.NodeCount() - 1), InvalidNodeID} {
			m, ok, err := d.NodeMeta(ctx, u, &read)
			want, valid := v.NodeMeta(u)
			if err != nil || m != want || valid != ok {
				t.Fatalf("%s node=%d got %+v %v %v want %+v %v", a.name, u, m, ok, err, want, valid)
			}
			id, ok, err := d.LookupByHash(ctx, m.KeyHash, &read)
			w, valid := v.LookupByHash(m.KeyHash)
			if err != nil || ok != valid || id != w {
				t.Fatal(id, w, err)
			}
			for _, root := range []NodeID{0, 4, 50, NodeID(v.NodeCount() - 1)} {
				hit, err := d.SubtreeContains(ctx, root, u, &read)
				if err != nil || hit != v.SubtreeContains(root, u) {
					t.Fatal(root, u, err)
				}
				for _, dir := range []Direction{0, DirOut, DirIn} {
					intersect.Dir, intersect.DirectOnly = dir, dir == DirIn
					filter := EdgeFilter{MinConfidence: 25}
					got, err := d.SubtreeUnionIntersectInto(ctx, u, root, filter, &intersect, []NodeID{9})
					want := v.SubtreeUnionIntersectInto(u, root, filter, &intersect, []NodeID{9})
					if err != nil || !slices.Equal(got, want) {
						t.Fatalf("%s root=%d u=%d dir=%d got %v want %v err %v", a.name, root, u, dir, got, want, err)
					}
				}
			}
		}
		seeds := []NodeID{0, 4, 4, 37, 90, InvalidNodeID}
		for _, cfg := range []PushPPRConfig{{TopK: 12}, {MaxHubDegree: 3, MaxPushes: 90}, {Dir: DirBoth, Filter: EdgeFilter{MinConfidence: 12}}, {Dir: DirIn, TypeWeights: &[256]uint32{0, 1, 2, 9}}, {HubTable: NewHubVectorTable([]HubVectorInput{{Node: 0, Entries: []HubVectorEntry{{Node: 1, WeightQ30: PPRScale}}}})}} {
			var local PushPPRScratch
			got, err := d.PushPPRInto(ctx, seeds, cfg, &push, nil)
			want := v.PushPPRInto(seeds, cfg, &local, nil)
			if err != nil || !slices.Equal(got, want) || push.LastStats() != local.LastStats() {
				t.Fatalf("%s cfg=%+v err=%v stats=%+v want=%+v", a.name, cfg, err, push.LastStats(), local.LastStats())
			}
		}
		dfa := analyzerWalkDFA()
		hits, flags, err := d.TypedWalkInto(ctx, dfa, seeds, UnknownDay, &walk, nil)
		want, mask, e := v.TypedWalkInto(dfa, seeds, UnknownDay, nil, nil)
		if err != nil || e != nil || flags != mask || !slices.Equal(hits, want) {
			t.Fatal(a.name, err, e, hits, want)
		}
		nodes := make([]NodeID, v.NodeCount())
		for i := range nodes {
			nodes[i] = NodeID(i)
		}
		got, err := d.SignedComponentsInto(ctx, nodes, 2, 4, UnknownDay, &signed)
		expected, e := v.SignedComponentsInto(nodes, 2, 4, UnknownDay, nil)
		if err != nil || e != nil || !reflect.DeepEqual(got, expected) {
			t.Fatal(a.name, err, e, len(got.Nodes), len(expected.Nodes))
		}
	}
}

func richView(t testing.TB) *VGraphReader {
	t.Helper()
	b := NewVGraphBuilder(13)
	if err := b.SetEdgePayloadWidth(2, 7); err != nil {
		t.Fatal(err)
	}
	for i := range 6 {
		if _, err := b.AddNode(NodeMeta{KeyHash: 0x1234567800000000 + uint64(i)}); err != nil {
			t.Fatal(err)
		}
	}
	sp, err := b.AddSpan(Span{DocOrd: 7, StartByte: 5, EndByte: 20, Flags: 3})
	if err != nil {
		t.Fatal(err)
	}
	for i := range 513 {
		if err := b.AddEdgeWithPayload(0, Edge{Target: 5, FromDay: Day(i - 200), Confidence: 128, Type: 2, Condition: uint16(i), Span: sp}, []byte{byte(i), 1, 2, 3, 4, 5, 6}); err != nil {
			t.Fatal(err)
		}
		if err := b.AddHyper(HyperTuple{Context: 2, Subject: 1, Object: 5, Span: sp, FromDay: Day(i - 250), Type: 2, Role: 3, Flags: uint16(i)}); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.SetColdRecord(4, bytes.Repeat([]byte{1, 2, 3, 4, 5}, 2111)); err != nil {
		t.Fatal(err)
	}
	data, err := b.SealBytes()
	if err != nil {
		t.Fatal(err)
	}
	v, err := OpenVGraphBytes(data)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { v.Close() })
	return v
}

func TestPagedRichView(t *testing.T) {
	v := richView(t)
	ctx := t.Context()
	for _, remote := range []bool{false, true} {
		d := fullRoutes(t, v, remote)
		var r ReadScratch
		data, ok, err := d.ColdRecordInto(ctx, 4, &r, []byte{8})
		expected, _ := v.ColdRecordInto(4, []byte{8})
		if err != nil || !ok || !bytes.Equal(data, expected) {
			t.Fatal(err, len(data), ok)
		}
		hf := HyperFilter{HasRole: true, Role: 3, HasMaxFromDay: true, MaxFromDay: 10}
		hyper, err := d.HyperByContextInto(ctx, 2, hf, &r, nil)
		if err != nil || !slices.Equal(hyper, v.HyperByContextInto(2, hf, nil)) {
			t.Fatal(err, len(hyper))
		}
		sp, ok, err := d.Span(ctx, 0, &r)
		expectedSpan, _ := v.Span(0)
		if err != nil || !ok || sp != expectedSpan {
			t.Fatal(sp, ok, err)
		}
		width, err := d.PayloadWidth(ctx, 2, &r)
		if err != nil || width != 7 {
			t.Fatal(width, err)
		}
		for _, in := range []bool{false, true} {
			id := NodeID(0)
			rows, local, visit := d.OutEdgesInto, v.OutEdgesInto, d.ForEachOutWithPayload
			if in {
				id = 5
				rows, local, visit = d.InEdgesInto, v.InEdgesInto, d.ForEachInWithPayload
			}
			edges, err := rows(ctx, id, EdgeFilter{}, &r, nil)
			if err != nil || !slices.Equal(edges, local(id, EdgeFilter{}, nil)) {
				t.Fatal(err, len(edges))
			}
			i := 0
			err = visit(ctx, id, AllEdgeTypesMask(), UnknownDay, &r, func(e Edge, p []byte) bool {
				if e != edges[i] || len(p) != 7 || p[0] != byte(i) || cap(p) != 7 {
					t.Fatal(i, e, p)
				}
				i++
				return true
			})
			if err != nil || i != len(edges) {
				t.Fatal(i, err)
			}
		}
		dfa := analyzerWalkDFA()
		dfa.SpanFilter = SpanFilter{Active: true, DocOrd: 7, StartByte: 2, EndByte: 13}
		dfa.Limits.MaxFanoutPerState = 300
		got, flags, err := d.TypedWalkInto(ctx, dfa, []NodeID{0}, UnknownDay, nil, nil)
		want, wflags, e := v.TypedWalkInto(dfa, []NodeID{0}, UnknownDay, nil, nil)
		if err != nil || e != nil || flags != wflags || !slices.Equal(got, want) {
			t.Fatal(flags, wflags, err, e, got, want)
		}
		var l, s PushPPRScratch
		scores, err := d.PushPPRInto(ctx, []NodeID{0}, PushPPRConfig{}, &s, nil)
		if err != nil || !slices.Equal(scores, v.PushPPRInto([]NodeID{0}, PushPPRConfig{}, &l, nil)) || s.LastStats() != l.LastStats() {
			t.Fatal(scores, err, s.LastStats(), l.LastStats())
		}
	}
}

func TestPagedReadFailure(t *testing.T) {
	v := richView(t)
	d := splitTraversal(t, v, 2, true)
	ctx := t.Context()
	if _, _, err := d.NodeMeta(ctx, 0, nil); !errors.Is(err, ErrMissingView) {
		t.Fatal(err)
	}
	if edges, err := d.OutEdgesInto(ctx, 0, EdgeFilter{}, nil, nil); err != nil || len(edges) != 513 {
		t.Fatal(err, len(edges))
	}
	var s PushPPRScratch
	original := d.routes[1].Client
	d.routes[1].Client = expandFunc(func(*Expansion, *ExpansionPage) error { return context.Canceled })
	if got, err := d.PushPPRInto(ctx, []NodeID{0}, PushPPRConfig{}, &s, []PPRScore{{Node: 1}}); !errors.Is(err, context.Canceled) || len(got) != 1 {
		t.Fatal(err, got)
	}
	d.routes[1].Client = original
	got, err := d.PushPPRInto(ctx, []NodeID{0}, PushPPRConfig{}, &s, nil)
	if err != nil || !slices.Equal(got, v.PushPPRInto([]NodeID{0}, PushPPRConfig{}, nil, nil)) {
		t.Fatal(err, got)
	}
}

func TestFileIntersectionScratch(t *testing.T) {
	v := richView(t)
	d := fullRoutes(t, v, false)
	w := fileWork(t, d.NodeCount())
	for range 2 {
		got, err := d.SubtreeUnionIntersectInto(t.Context(), 0, 5, EdgeFilter{}, &w.Intersection, w.Nodes)
		if err != nil || !slices.Equal(got, []NodeID{5}) || cap(w.Intersection.remote.candidates) != int(d.count) {
			t.Fatal(got, err)
		}
		ids, err := d.TraverseTypedInto(t.Context(), []NodeID{0}, 1, DirOut, EdgeFilter{}, &w.Traversal, w.Nodes)
		if err != nil || !slices.Equal(ids, []NodeID{0, 5}) {
			t.Fatal(ids, err)
		}
	}
}

func TestPagedUnweightedPushFilter(t *testing.T) {
	v := richView(t)
	d := fullRoutes(t, v, true)
	f := EdgeFilter{HasType: true, Type: 2, HasMaxFromDay: true, MaxFromDay: 10, MinConfidence: 120}
	cfg := PushPPRConfig{Filter: f, Dir: DirBoth}
	got, err := d.PushPPRInto(t.Context(), []NodeID{0}, cfg, nil, nil)
	if err != nil || !slices.Equal(got, v.PushPPRInto([]NodeID{0}, cfg, nil, nil)) {
		t.Fatal(got, err)
	}
}

func TestWeightedPushReusesHubPages(t *testing.T) {
	v := richView(t)
	d := fullRoutes(t, v, false)
	shard := d.routes[0].Client
	requests := 0
	d.routes[0].Client = expandFunc(func(q *Expansion, p *ExpansionPage) error {
		requests++
		return shard.Expand(q, p)
	})
	seeds := []NodeID{0}
	cfg := PushPPRConfig{TypeWeights: &[256]uint32{2: 3}}
	want := v.PushPPRInto(seeds, cfg, nil, nil)
	var scratch PushPPRScratch
	for query := 1; query <= 2; query++ {
		got, err := d.PushPPRInto(t.Context(), seeds, cfg, &scratch, nil)
		if err != nil || !slices.Equal(got, want) {
			t.Fatalf("got %v, %v, want %v", got, err, want)
		}
		// 513 detailed edges occupy three pages. Fetch each once per
		// query, including when a previous query reused the same scratch.
		if requests != 3*query {
			t.Fatalf("after %d queries fetched %d hub pages", query, requests)
		}
	}
}
