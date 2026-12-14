package compact

import (
	"bytes"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/corpus/delta"
)

const testDim = 4

var allQuantKinds = []delta.QuantKind{delta.QuantSQ8, delta.QuantFloat32, delta.QuantNone}

// tdoc is a test document. Its payload is "<identity>|<body>" so tests can
// supply an IdentityFunc that reads the identity back.
type tdoc struct {
	ext   uint64
	ord   uint32
	ident string
	terms map[string]uint32
	ver   int
	noVec bool
	// bump shifts the vector without touching the payload.
	bump float32
}

// td builds a document from a spec such as "alpha:2 beta".
func td(ext uint64, ord uint32, ver int, spec string) tdoc {
	d := tdoc{ext: ext, ord: ord, ver: ver, ident: "id-" + strconv.FormatUint(ext, 10), terms: map[string]uint32{}}
	for _, f := range strings.Fields(spec) {
		term, tfStr, ok := strings.Cut(f, ":")
		tf := uint64(1)
		if ok {
			tf, _ = strconv.ParseUint(tfStr, 10, 32)
		}
		d.terms[term] += uint32(tf)
	}
	return d
}

func (d tdoc) payload() []byte {
	return []byte(d.ident + "|body-" + strconv.FormatUint(d.ext, 10) + "-v" + strconv.Itoa(d.ver))
}

func (d tdoc) tokens() uint32 {
	var n uint32
	for _, tf := range d.terms {
		n += tf
	}
	return n
}

func (d tdoc) vector() []float32 {
	e, v := float32(d.ext%97), float32(d.ver)
	return []float32{e*0.5 + v + d.bump, 3 - e*0.25, v*1.5 - 1, e*0.125 + 0.75}
}

func (d tdoc) termFreqs() []delta.TermFreq {
	out := make([]delta.TermFreq, 0, len(d.terms))
	for term, tf := range d.terms {
		out = append(out, delta.TermFreq{Term: term, TF: tf})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Term < out[j].Term })
	return out
}

func (d tdoc) input(quant delta.QuantKind) delta.DeltaDocInput {
	in := delta.DeltaDocInput{
		ExternalID:    d.ext,
		GlobalOrdinal: d.ord,
		Flags:         uint32(d.ext) << 1,
		TokenCount:    d.tokens(),
		Payload:       d.payload(),
		Terms:         d.termFreqs(),
	}
	if quant != delta.QuantNone && !d.noVec {
		in.Vector = d.vector()
	}
	return in
}

// tdelta describes one delta segment.
type tdelta struct {
	seq    uint64
	tag    string
	shadow []uint32
	tombs  []uint64
	docs   []tdoc
	sdf    map[string]uint32
}

func buildSegment(t testing.TB, baseGen uint64, quant delta.QuantKind, d tdelta) []byte {
	t.Helper()
	cfg := delta.BuilderConfig{SourceTag: d.tag, QuantKind: quant, ExplicitOrdinals: true}
	if quant != delta.QuantNone {
		cfg.VectorDim = testDim
	}
	b, err := delta.NewBuilder(baseGen, d.seq, cfg)
	if err != nil {
		t.Fatalf("NewBuilder: %v", err)
	}
	for _, ord := range d.shadow {
		if err := b.ShadowBaseOrdinal(ord); err != nil {
			t.Fatalf("ShadowBaseOrdinal(%d): %v", ord, err)
		}
	}
	for _, ext := range d.tombs {
		if err := b.TombstoneExternalID(ext); err != nil {
			t.Fatalf("TombstoneExternalID(%d): %v", ext, err)
		}
	}
	for _, doc := range d.docs {
		if err := b.AddDoc(doc.input(quant)); err != nil {
			t.Fatalf("AddDoc(ext %d): %v", doc.ext, err)
		}
	}
	for term, df := range d.sdf {
		if err := b.RecordShadowedTermDF(term, df); err != nil {
			t.Fatalf("RecordShadowedTermDF(%q): %v", term, err)
		}
	}
	raw, _, err := b.BuildBytes()
	if err != nil {
		t.Fatalf("BuildBytes: %v", err)
	}
	return raw
}

func openSegment(t testing.TB, raw []byte) *delta.Segment {
	t.Helper()
	seg, err := delta.OpenBytes(raw)
	if err != nil {
		t.Fatalf("delta.OpenBytes: %v", err)
	}
	t.Cleanup(func() { _ = seg.Close() })
	return seg
}

func openStack(t testing.TB, baseGen uint64, blobs ...[]byte) *delta.DeltaStack {
	t.Helper()
	st, err := delta.OpenStackBytes(blobs, delta.WithExpectedBaseGen(baseGen), delta.WithAllowMixedSourceTags(true))
	if err != nil {
		t.Fatalf("delta.OpenStackBytes: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

// newBase builds a base segment whose documents take ordinals in slice order.
func newBase(t testing.TB, gen uint64, quant delta.QuantKind, docs []tdoc) (*SegmentBase, []byte) {
	t.Helper()
	for i := range docs {
		docs[i].ord = uint32(i)
	}
	raw := buildSegment(t, gen, quant, tdelta{tag: "feed", docs: docs})
	base, err := NewSegmentBase(openSegment(t, raw))
	if err != nil {
		t.Fatalf("NewSegmentBase: %v", err)
	}
	return base, raw
}

func openBase(t testing.TB, raw []byte) *SegmentBase {
	t.Helper()
	base, err := NewSegmentBase(openSegment(t, raw))
	if err != nil {
		t.Fatalf("NewSegmentBase: %v", err)
	}
	return base
}

// model is an independent oracle: it replays the base and deltas in order with
// plain maps and knows nothing about the compaction implementation.
type model struct {
	live    map[uint64]tdoc
	inBase  map[uint64]bool
	removed map[uint64]bool
}

func newModel(base []tdoc, deltas ...tdelta) *model {
	m := &model{live: map[uint64]tdoc{}, inBase: map[uint64]bool{}, removed: map[uint64]bool{}}
	for i, d := range base {
		d.ord = uint32(i)
		m.live[d.ext] = d
		m.inBase[d.ext] = true
	}
	for _, dl := range deltas {
		for _, ord := range dl.shadow {
			ext := base[ord].ext
			if m.inBase[ext] {
				delete(m.live, ext)
				delete(m.inBase, ext)
				m.removed[ext] = true
			}
		}
		for _, ext := range dl.tombs {
			delete(m.live, ext)
			delete(m.inBase, ext)
			m.removed[ext] = true
		}
		for _, d := range dl.docs {
			m.live[d.ext] = d
			delete(m.inBase, d.ext)
			delete(m.removed, d.ext)
		}
	}
	return m
}

func (m *model) sorted() []tdoc {
	out := make([]tdoc, 0, len(m.live))
	for _, d := range m.live {
		out = append(out, d)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ext < out[j].ext })
	return out
}

func (m *model) graveyard() []uint64 {
	out := make([]uint64, 0, len(m.removed))
	for ext := range m.removed {
		out = append(out, ext)
	}
	slices.Sort(out)
	return out
}

func (m *model) df() (map[string]uint64, uint64) {
	df := map[string]uint64{}
	var total uint64
	for _, d := range m.live {
		total += uint64(d.tokens())
		for term := range d.terms {
			df[term]++
		}
	}
	return df, total
}

// scenario is the shared fixture: a base whose ordinals are deliberately not in
// ExternalID order and three deltas exercising every supersession path.
//
//	base:    0:50  1:10  2:40  3:20  4:30  5:60
//	delta 1: shadows ordinal 2 (40), tombstones 60, replaces 10, adds 70
//	delta 2: tombstones 20, replaces 70 again, re-adds 60, adds 80
//	delta 4: tombstones 80, adds 5
//
// Live afterwards, in ExternalID order: 5, 10, 30, 50, 60, 70.
func scenario() ([]tdoc, []tdelta) {
	base := []tdoc{
		td(50, 0, 0, "alpha:2 beta"),
		td(10, 1, 0, "beta gamma:3"),
		td(40, 2, 0, "gamma"),
		td(20, 3, 0, "alpha"),
		td(30, 4, 0, "delta alpha"),
		td(60, 5, 0, "beta:2"),
	}
	deltas := []tdelta{
		{seq: 1, tag: "feed", shadow: []uint32{2}, tombs: []uint64{60}, docs: []tdoc{
			td(10, 6, 1, "beta epsilon"),
			td(70, 7, 0, "zeta"),
		}},
		{seq: 2, tag: "feed", tombs: []uint64{20}, docs: []tdoc{
			td(70, 8, 1, "zeta:2 alpha"),
			td(60, 9, 1, "beta eta"),
			td(80, 10, 0, "theta"),
		}},
		{seq: 4, tag: "feed", tombs: []uint64{80}, docs: []tdoc{
			td(5, 11, 0, "alpha iota"),
		}},
	}
	return base, deltas
}

const scenarioBaseGen = 5

type fixture struct {
	quant   delta.QuantKind
	base    *SegmentBase
	baseRaw []byte
	blobs   [][]byte
	stack   *delta.DeltaStack
	model   *model
	view    View
	deltas  []tdelta
	docs    []tdoc
}

func newFixture(t testing.TB, quant delta.QuantKind, extra ...tdelta) *fixture {
	t.Helper()
	return newFixtureAt(t, quant, scenarioBaseGen, extra...)
}

func newFixtureAt(t testing.TB, quant delta.QuantKind, baseGen uint64, extra ...tdelta) *fixture {
	t.Helper()
	baseDocs, deltas := scenario()
	deltas = append(deltas, extra...)
	base, baseRaw := newBase(t, baseGen, quant, baseDocs)
	f := &fixture{quant: quant, base: base, baseRaw: baseRaw, deltas: deltas, docs: baseDocs}
	for _, d := range deltas {
		f.blobs = append(f.blobs, buildSegment(t, baseGen, quant, d))
	}
	f.stack = openStack(t, baseGen, f.blobs...)
	f.model = newModel(baseDocs, deltas...)
	f.view = View{Base: base, Stack: f.stack}
	return f
}

// sourceVectors returns the stored vector of the newest version of every
// document, read straight from the source segments.
func sourceVectors(t testing.TB, f *fixture) map[uint64]Vector {
	t.Helper()
	out := map[uint64]Vector{}
	for ord := range f.base.DocCount() {
		doc, err := f.base.Doc(ord)
		if err != nil {
			t.Fatal(err)
		}
		out[doc.ExternalID] = doc.Vector
	}
	for i := range f.stack.Len() {
		seg, _ := f.stack.Segment(i)
		for localOrd := range seg.DocCount() {
			doc, err := segmentDoc(seg, localOrd, nil)
			if err != nil {
				t.Fatal(err)
			}
			out[doc.ExternalID] = doc.Vector
		}
	}
	return out
}

func vectorsEqual(a, b Vector) bool {
	if (a.SQ8 == nil) != (b.SQ8 == nil) {
		return false
	}
	if a.SQ8 != nil {
		return bytes.Equal(a.SQ8.Codes, b.SQ8.Codes) &&
			math.Float32bits(a.SQ8.MinVal) == math.Float32bits(b.SQ8.MinVal) &&
			math.Float32bits(a.SQ8.Scale) == math.Float32bits(b.SQ8.Scale)
	}
	if len(a.Float32) != len(b.Float32) {
		return false
	}
	for i := range a.Float32 {
		if math.Float32bits(a.Float32[i]) != math.Float32bits(b.Float32[i]) {
			return false
		}
	}
	return true
}

// checkDocMatchesModel compares one materialized document with the oracle.
func checkDocMatchesModel(t testing.TB, got Doc, want tdoc, wantVec Vector, quant delta.QuantKind) {
	t.Helper()
	if got.ExternalID != want.ext || !bytes.Equal(got.Payload, want.payload()) ||
		got.TokenCount != want.tokens() || got.Flags != uint32(want.ext)<<1 {
		t.Fatalf("document 0x%x differs from the oracle: %+v", want.ext, got)
	}
	if !slices.Equal(got.Terms, want.termFreqs()) {
		t.Fatalf("document 0x%x terms = %v, want %v", want.ext, got.Terms, want.termFreqs())
	}
	if quant == delta.QuantNone {
		if !got.Vector.IsZero() {
			t.Fatalf("document 0x%x unexpectedly has a vector", want.ext)
		}
		return
	}
	if !vectorsEqual(got.Vector, wantVec) {
		t.Fatalf("document 0x%x stored vector changed: got %+v want %+v", want.ext, got.Vector, wantVec)
	}
}

func identityOf(payload []byte) ([]byte, error) {
	ident, _, _ := bytes.Cut(payload, []byte("|"))
	return ident, nil
}

func rankQueries() [][]float32 {
	return [][]float32{
		{1, 0, 0, 0}, {0, 1, 0, 0}, {2.5, 2, -1, 1}, {30, -10, 0.5, 8}, {-1, 3, 1, 0.75},
	}
}

// candidateBase builds a base segment directly from oracle documents, the way
// a faulty or stale compaction might.
func candidateBase(t testing.TB, gen uint64, quant delta.QuantKind, docs []tdoc) *SegmentBase {
	t.Helper()
	base, _ := newBase(t, gen, quant, slices.Clone(docs))
	return base
}

// memBase is a slice-backed BaseReader used to present malformed bases.
type memBase struct {
	gen   uint64
	docs  []Doc
	quant delta.QuantKind
}

func (m memBase) Gen() uint64      { return m.gen }
func (m memBase) DocCount() uint32 { return uint32(len(m.docs)) }
func (m memBase) VectorDim() uint16 {
	if m.quant == delta.QuantNone {
		return 0
	}
	return testDim
}
func (m memBase) QuantKind() delta.QuantKind { return m.quant }
func (m memBase) TotalTokens() uint64 {
	var n uint64
	for _, d := range m.docs {
		n += uint64(d.TokenCount)
	}
	return n
}
func (m memBase) Doc(ord uint32) (Doc, error) { return m.docs[ord], nil }
func (m memBase) DocMeta(ord uint32) (uint64, uint32, error) {
	return m.docs[ord].ExternalID, m.docs[ord].TokenCount, nil
}
func (m memBase) LookupExternalID(ext uint64) (uint32, bool) {
	for i, d := range m.docs {
		if d.ExternalID == ext {
			return uint32(i), true
		}
	}
	return 0, false
}
func (m memBase) ForEachTerm(fn func(string, uint64) bool) {
	df := map[string]uint64{}
	for _, d := range m.docs {
		for _, tf := range d.Terms {
			df[tf.Term]++
		}
	}
	terms := make([]string, 0, len(df))
	for term := range df {
		terms = append(terms, term)
	}
	slices.Sort(terms)
	for _, term := range terms {
		if !fn(term, df[term]) {
			return
		}
	}
}
