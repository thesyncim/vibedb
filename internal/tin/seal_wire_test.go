package tin

import (
	"bytes"
	"reflect"
	"strings"
	"testing"
)

// wireRoundTrip seals every term of ix, remarshals each sealed list, and
// demands structural identity plus byte stability.
func wireRoundTrip(t *testing.T, ix *Index) map[uint64][]byte {
	t.Helper()
	wires := map[uint64][]byte{}
	ix.postIdx.ForEach(func(term uint64, idx uint32) {
		p := &ix.postHdrs[idx]
		if p.sealed == nil {
			return
		}
		w, err := p.sealed.marshal()
		if err != nil {
			t.Fatalf("term %d: marshal: %v", term, err)
		}
		if len(w) != p.sealed.wireLen() {
			t.Fatalf("term %d: wire %d != predicted %d", term, len(w), p.sealed.wireLen())
		}
		rt, err := UnmarshalSealed(w)
		if err != nil {
			t.Fatalf("term %d: unmarshal: %v", term, err)
		}
		if !reflect.DeepEqual(rt, p.sealed) {
			t.Fatalf("term %d: round trip changed structure", term)
		}
		w2, err := rt.marshal()
		if err != nil || !bytes.Equal(w, w2) {
			t.Fatalf("term %d: remarshal unstable", term)
		}
		wires[term] = w
	})
	if len(wires) == 0 {
		t.Fatal("no sealed lists to round-trip")
	}
	return wires
}

func TestSealWireRoundTrip(t *testing.T) {
	// Single-block, two-block, and multi-block shapes; tiny lists stay
	// open under adopt-if-smaller, so sizes start where sealing bites.
	for _, n := range []int{128, 129, 300, 2000} {
		ix := topKExactIndex(t, false, n)
		ix.Seal()
		wires := wireRoundTrip(t, ix)
		// A receiving node swaps in the shipped lists: Match and Score
		// must agree bit-exactly with the pristine twin.
		twin := topKExactIndex(t, false, n)
		twin.Seal()
		for term, w := range wires {
			rt, err := UnmarshalSealed(w)
			if err != nil {
				t.Fatal(err)
			}
			ix.postingsOf(term).sealed = rt
		}
		for _, term := range []string{"zipf", "common", "rare"} {
			q := Query{Op: OpTerm, Term: mustHash(t, term)}
			if !reflect.DeepEqual(ix.Match(q, nil), twin.Match(q, nil)) {
				t.Fatalf("n=%d term=%q: shipped match differs", n, term)
			}
			for _, topK := range []int{0, 1, 10} {
				if !reflect.DeepEqual(ix.Score(q, topK, nil), twin.Score(q, topK, nil)) {
					t.Fatalf("n=%d term=%q topK=%d: shipped score differs", n, term, topK)
				}
			}
		}
		and := Query{Op: OpAnd, Kids: []Query{
			{Op: OpTerm, Term: mustHash(t, "zipf")},
			{Op: OpTerm, Term: mustHash(t, "common")},
		}}
		if !reflect.DeepEqual(ix.Match(and, nil), twin.Match(and, nil)) {
			t.Fatalf("n=%d: shipped AND match differs", n)
		}
	}
}

// TestSealSaturatedCheckpoint proves the 0xFFFF checkpoint escape stays
// exact: 64 documents with 2500 occurrences each pack 2499 gap bits per
// row, so anchors past row 16 saturate. Saturated rows must still decode
// bit-identical positions through the rewalk path, round-trip byte-stable,
// and agree with the open twin on term, phrase, and boosted queries.
func TestSealSaturatedCheckpoint(t *testing.T) {
	const docs, per = 64, 2500
	body := strings.Repeat("zarg ", per)
	texts := make(map[DocID]string, docs)
	for i := 0; i < docs; i++ {
		texts[DocID(1+i)] = body
	}
	open, sealed := sealTwin(t, texts)
	var term uint64
	var s *sealedPostings
	sealed.postIdx.ForEach(func(h uint64, idx uint32) {
		p := &sealed.postHdrs[idx]
		if p.sealed != nil && p.sealed.n == docs {
			term, s = h, p.sealed
		}
	})
	if s == nil {
		t.Fatal("zarg list did not seal")
	}
	saturated := false
	for _, c := range s.blk[0].posCkpt {
		if c == 0xFFFF {
			saturated = true
		}
	}
	if !saturated {
		t.Fatal("no checkpoint saturated, test is vacuous")
	}
	w, err := s.marshal()
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	rt, err := UnmarshalSealed(w)
	if err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if !reflect.DeepEqual(rt, s) {
		t.Fatal("round trip changed saturated structure")
	}
	w2, err := rt.marshal()
	if err != nil || !bytes.Equal(w, w2) {
		t.Fatal("remarshal unstable")
	}
	// Positions through saturated rows must match the open twin
	// exactly, including a doc past the first saturated anchor.
	op := open.postingsOf(term)
	for _, doc := range []DocID{1, 33, 64} {
		got, _, ok := sealed.sealedRowPositions(s, doc, nil)
		if !ok {
			t.Fatalf("doc %d: positions missing", doc)
		}
		var want []uint32
		for g, id := range op.ids {
			if id == doc {
				want = op.pos[op.off[g]:op.off[g+1]]
				break
			}
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("doc %d: %d positions, want %d", doc, len(got), len(want))
		}
	}
	for _, input := range []string{`zarg`, `"zarg zarg"`, `zarg^2`} {
		qs, err := sealed.ParseTINQL(input)
		if err != nil {
			t.Fatalf("sealed parse %q: %v", input, err)
		}
		qo, err := open.ParseTINQL(input)
		if err != nil {
			t.Fatalf("open parse %q: %v", input, err)
		}
		if got, want := sealed.matchString(qs), open.matchString(qo); got != want {
			t.Fatalf("%q match differs", input)
		}
		if got, want := sealed.scoreString(qs), open.scoreString(qo); got != want {
			t.Fatalf("%q score differs", input)
		}
	}
}

func TestSealWireRejects(t *testing.T) {
	ix := topKExactIndex(t, false, 300)
	ix.Seal()
	var good []byte
	nb := 0
	ix.postIdx.ForEach(func(_ uint64, idx uint32) {
		if good != nil {
			return
		}
		p := &ix.postHdrs[idx]
		if p.sealed != nil {
			good, _ = p.sealed.marshal()
			nb = len(p.sealed.blk)
		}
	})
	// Field offsets from the layout: header 21, first 8/block,
	// directory 45/block (rows 1, widths 4, maxTF 4, minDocLen 4, offsets 16, ckpts 16).
	blk0 := 21 + 8*nb
	corrupt := func(mut func([]byte)) []byte {
		b := bytes.Clone(good)
		mut(b)
		return b
	}
	cases := map[string][]byte{
		"empty": {},
		"short": good[:3],
		"magic": corrupt(func(b []byte) { b[0] ^= 0xff }),
		// The format is unreleased: only sealWireVersion (1) is accepted,
		// so zero (0) and newer (2) version bytes fail closed.
		"zeroVersion":   corrupt(func(b []byte) { b[4] = 0 }),
		"futureVersion": corrupt(func(b []byte) { b[4] = 2 }),
		"zeroBlocks":    corrupt(func(b []byte) { b[17], b[18], b[19], b[20] = 0, 0, 0, 0 }),
		"hugeBlocks":    corrupt(func(b []byte) { b[17], b[18], b[19], b[20] = 0xff, 0xff, 0xff, 0xff }),
		"wideIdWidth":   corrupt(func(b []byte) { b[blk0+1] = 33 }),
		"wideWidth":     corrupt(func(b []byte) { b[blk0+2] = 33 }),
		"zeroPosWidth":  corrupt(func(b []byte) { b[blk0+3] = 0 }),
		// baseW sits fourth in the widths; both directions fail.
		"zeroBaseWidth": corrupt(func(b []byte) { b[blk0+4] = 0 }),
		"wideBaseWidth": corrupt(func(b []byte) { b[blk0+4] = 33 }),
		"zeroMaxTF":     corrupt(func(b []byte) { b[blk0+5], b[blk0+6], b[blk0+7], b[blk0+8] = 0, 0, 0, 0 }),
		"zeroCntWBadMaxTF": corrupt(func(b []byte) {
			b[blk0+2] = 0
			b[blk0+5], b[blk0+6], b[blk0+7], b[blk0+8] = 2, 0, 0, 0
		}),
		"contigOverflow": corrupt(func(b []byte) {
			// first[0] = math.MaxUint64, idW = 0, rows > 1 => wrap-around.
			for j := 0; j < 8; j++ {
				b[21+j] = 0xff
			}
			b[blk0+1] = 0
		}),
		// rows rides as rows-1: 0xff decodes to 256 rows, over the
		// 128-row cap.
		"badRows": corrupt(func(b []byte) { b[blk0] = 0xff }),
		"badOff": corrupt(func(b []byte) {
			b[blk0+13], b[blk0+14], b[blk0+15], b[blk0+16] = 0xff, 0xff, 0xff, 0xff
		}),
		"badBaseOff": corrupt(func(b []byte) {
			b[blk0+25], b[blk0+26], b[blk0+27], b[blk0+28] = 0xff, 0xff, 0xff, 0xff
		}),
		"truncTail": good[:len(good)-1],
		"truncMid":  good[:len(good)/2],
	}
	// A stream length claiming gigabytes with no bytes behind it.
	idsLen := blk0 + 45*nb
	huge := corrupt(func(b []byte) {
		b[idsLen], b[idsLen+1], b[idsLen+2], b[idsLen+3] = 0xff, 0xff, 0xff, 0xff
	})
	cases["hugeStream"] = huge
	for name, b := range cases {
		if _, err := UnmarshalSealed(b); err == nil {
			t.Fatalf("%s: corrupt wire accepted", name)
		}
	}
	// The huge claim must fail at the stream length, before the make:
	// the exact failure names the pre-make bounds check. (Error values
	// themselves allocate, so alloc counting cannot isolate the make.)
	_, err := UnmarshalSealed(huge)
	if err == nil || !strings.Contains(err.Error(), "bad ids length") {
		t.Fatalf("huge stream length failed as %v", err)
	}
	if _, err := (*sealedPostings)(nil).marshal(); err == nil {
		t.Fatal("nil marshal accepted")
	}
}

func BenchmarkSealWire(b *testing.B) {
	ix := skewTopKIndex(b, true)
	var lists []*sealedPostings
	var total uint64
	ix.postIdx.ForEach(func(_ uint64, idx uint32) {
		p := &ix.postHdrs[idx]
		if p.sealed != nil {
			lists = append(lists, p.sealed)
			total += p.sealed.sealedBytes()
		}
	})
	wires := make([][]byte, len(lists))
	for i, s := range lists {
		w, err := s.marshal()
		if err != nil {
			b.Fatal(err)
		}
		wires[i] = w
	}
	var wireTotal int
	for _, w := range wires {
		wireTotal += len(w)
	}
	b.ReportMetric(float64(wireTotal)/float64(total)*100, "%-of-sealed")
	b.Run("Marshal", func(b *testing.B) {
		b.SetBytes(int64(total))
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			for _, s := range lists {
				_, _ = s.marshal()
			}
		}
	})
	b.Run("Unmarshal", func(b *testing.B) {
		b.SetBytes(int64(wireTotal))
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			for _, w := range wires {
				_, _ = UnmarshalSealed(w)
			}
		}
	})
}
