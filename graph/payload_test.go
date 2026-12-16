package graph

import (
	"bytes"
	"errors"
	"testing"
)

func TestPublicGraphEdgePayloadParityAndDelta(t *testing.T) {
	mb := NewMemoryBuilder(10)
	vb := NewVGraphBuilder(10)

	if err := mb.SetEdgePayloadWidth(1, 8); err != nil {
		t.Fatal(err)
	}
	if err := mb.SetEdgePayloadWidth(200, 24); err != nil {
		t.Fatal(err)
	}
	if err := vb.SetEdgePayloadWidth(1, 8); err != nil {
		t.Fatal(err)
	}
	if err := vb.SetEdgePayloadWidth(200, 24); err != nil {
		t.Fatal(err)
	}
	if err := vb.SetEdgePayloadWidth(2, MaxEdgePayloadWidth+1); !errors.Is(err, ErrInvalidPayloadWidth) {
		t.Fatalf("width>64 err=%v, want ErrInvalidPayloadWidth", err)
	}
	if err := mb.SetEdgePayloadWidth(2, MaxEdgePayloadWidth+1); !errors.Is(err, ErrInvalidPayloadWidth) {
		t.Fatalf("memory width>64 err=%v, want ErrInvalidPayloadWidth", err)
	}

	for i := range 4 {
		nm := NodeMeta{KeyHash: uint64(i + 100), Kind: NodeKind(i + 1), FromDay: Day(-100 + i*50), ToDay: UnknownDay}
		if _, err := mb.AddNode(nm); err != nil {
			t.Fatal(err)
		}
		if _, err := vb.AddNode(nm); err != nil {
			t.Fatal(err)
		}
	}

	p8 := []byte("payload8")
	p24 := []byte("0123456789abcdefghijklmn")
	e0 := Edge{Target: 1, Span: InvalidSpanID, FromDay: -50, Type: 1, Confidence: 200}
	e1 := Edge{Target: 2, Span: InvalidSpanID, FromDay: 0, Type: 200, Confidence: 180}
	e2 := Edge{Target: 3, Span: InvalidSpanID, FromDay: 25, Type: 5, Confidence: 150} // width == 0

	if err := mb.AddEdgeWithPayload(0, e0, p8); err != nil {
		t.Fatal(err)
	}
	if err := vb.AddEdgeWithPayload(0, e0, p8); err != nil {
		t.Fatal(err)
	}
	if err := mb.AddEdgeWithPayload(0, e1, p24); err != nil {
		t.Fatal(err)
	}
	if err := vb.AddEdgeWithPayload(0, e1, p24); err != nil {
		t.Fatal(err)
	}
	if err := mb.AddEdge(0, e2); err != nil {
		t.Fatal(err)
	}
	if err := vb.AddEdge(0, e2); err != nil {
		t.Fatal(err)
	}

	mr, err := mb.Build()
	if err != nil {
		t.Fatal(err)
	}
	defer mr.Close()

	raw, err := vb.SealBytes()
	if err != nil {
		t.Fatal(err)
	}
	vr, err := OpenVGraphBytes(raw)
	if err != nil {
		t.Fatal(err)
	}
	defer vr.Close()

	h := NewHandle(vr)
	defer h.Close()

	// EmptyReader defaults.
	var er EmptyReader
	if er.PayloadWidth(1) != 0 {
		t.Fatal("EmptyReader.PayloadWidth != 0")
	}
	er.ForEachOutWithPayload(0, AllEdgeTypesMask(), UnknownDay, func(Edge, []byte) bool {
		t.Fatal("EmptyReader should not yield edges")
		return true
	})

	// Exact View parity across MemoryReader, VGraphReader, and Handle.
	type rec struct {
		e Edge
		p []byte
	}
	collect := func(v View, out bool, node NodeID, mask EdgeTypeMask, asOf Day) []rec {
		var res []rec
		fn := func(e Edge, p []byte) bool {
			if p != nil && cap(p) != len(p) {
				t.Fatalf("non-3-index payload cap=%d len=%d", cap(p), len(p))
			}
			var cp []byte
			if p != nil {
				cp = append([]byte(nil), p...)
			}
			res = append(res, rec{e: e, p: cp})
			return true
		}
		if out {
			v.ForEachOutWithPayload(node, mask, asOf, fn)
		} else {
			v.ForEachInWithPayload(node, mask, asOf, fn)
		}
		return res
	}

	// Empty EdgeTypeMask{} and EdgeTypeMaskOf() fail closed (zero edges).
	if len(collect(mr, true, 0, EdgeTypeMask{}, UnknownDay)) != 0 ||
		len(collect(vr, true, 0, EdgeTypeMaskOf(), UnknownDay)) != 0 ||
		len(collect(h, true, 0, EdgeTypeMask{}, UnknownDay)) != 0 {
		t.Fatal("empty EdgeTypeMask must match zero edges")
	}

	masks := []EdgeTypeMask{
		AllEdgeTypesMask(),
		EdgeTypeMask{},
		EdgeTypeMaskOf(1),
		EdgeTypeMaskOf(200, 5),
		EdgeTypeMaskOf(1).With(5).Without(1),
	}
	days := []Day{UnknownDay, -50, 0, 100}
	for _, m := range masks {
		for _, d := range days {
			mOut := collect(mr, true, 0, m, d)
			vOut := collect(vr, true, 0, m, d)
			hOut := collect(h, true, 0, m, d)
			if len(mOut) != len(vOut) || len(mOut) != len(hOut) {
				t.Fatalf("Out parity len mismatch mask=%v day=%d: mr=%d vr=%d h=%d", m, d, len(mOut), len(vOut), len(hOut))
			}
			for i := range mOut {
				if mOut[i].e != vOut[i].e || !bytes.Equal(mOut[i].p, vOut[i].p) ||
					mOut[i].e != hOut[i].e || !bytes.Equal(mOut[i].p, hOut[i].p) {
					t.Fatalf("Out parity item %d mismatch", i)
				}
			}
			for dst := NodeID(1); dst <= 3; dst++ {
				mIn := collect(mr, false, dst, m, d)
				vIn := collect(vr, false, dst, m, d)
				if len(mIn) != len(vIn) {
					t.Fatalf("In parity dst=%d len mismatch", dst)
				}
				for i := range mIn {
					if mIn[i].e != vIn[i].e || !bytes.Equal(mIn[i].p, vIn[i].p) {
						t.Fatalf("In parity dst=%d item %d mismatch", dst, i)
					}
				}
			}
		}
	}

	// Closed MemoryReader must yield zero edges.
	if err := mr.Close(); err != nil {
		t.Fatal(err)
	}
	if len(collect(mr, true, 0, AllEdgeTypesMask(), UnknownDay)) != 0 ||
		len(collect(mr, false, 1, AllEdgeTypesMask(), UnknownDay)) != 0 {
		t.Fatal("closed MemoryReader unexpectedly yielded edges")
	}

	// Verify direct CSR uint64 index payload copies on VGraphReader.
	outStart, outEnd, ok := vr.OutEdgeRange(0)
	if !ok || outEnd-outStart != 3 {
		t.Fatalf("OutEdgeRange(0) = (%d, %d, %v)", outStart, outEnd, ok)
	}
	inStart, inEnd, ok := vr.InEdgeRange(2)
	if !ok || inEnd-inStart != 1 {
		t.Fatalf("InEdgeRange(2) = (%d, %d, %v)", inStart, inEnd, ok)
	}
	var cbuf [MaxEdgePayloadWidth]byte
	if !vr.OutEdgePayloadCopy(outStart, cbuf[:]) || !bytes.Equal(cbuf[:8], p8) {
		t.Fatal("OutEdgePayloadCopy(0) failed")
	}
	if !vr.OutEdgePayloadCopy(outStart+1, cbuf[:]) || !bytes.Equal(cbuf[:24], p24) {
		t.Fatal("OutEdgePayloadCopy(1) failed")
	}
	if !vr.InEdgePayloadCopy(inStart, cbuf[:]) || !bytes.Equal(cbuf[:24], p24) {
		t.Fatal("InEdgePayloadCopy(inStart) failed")
	}

	// Verify public DeltaBuilder / DeltaOverlay payload guard, upsert & survival after base.Close().
	db, err := NewDeltaBuilder(vr, 11)
	if err != nil {
		t.Fatal(err)
	}
	// Edge type 5 already exists in base with width 0 -> 0->8 must fail closed.
	if err := db.SetEdgePayloadWidth(5, 8); !errors.Is(err, ErrInvalidPayloadWidth) {
		t.Fatalf("DeltaBuilder.SetEdgePayloadWidth(existing type 5, 8) err=%v, want ErrInvalidPayloadWidth", err)
	}
	// Unused edge type 77 succeeds.
	if err := db.SetEdgePayloadWidth(77, 6); err != nil {
		t.Fatal(err)
	}
	p8Updated := []byte("UPDATED8")
	if err := db.UpsertEdgeWithPayload(0, e0, p8Updated); err != nil {
		t.Fatal(err)
	}
	p6 := []byte("sixbyt")
	eNew := Edge{Target: 3, Span: InvalidSpanID, FromDay: 10, Type: 77, Confidence: 255}
	if err := db.AddEdgeWithPayload(1, eNew, p6); err != nil {
		t.Fatal(err)
	}
	ov, err := db.Build()
	if err != nil {
		t.Fatal(err)
	}
	defer ov.Close()

	if err := vr.Close(); err != nil {
		t.Fatal(err)
	}

	if ov.PayloadWidth(1) != 8 || ov.PayloadWidth(200) != 24 || ov.PayloadWidth(77) != 6 {
		t.Fatal("DeltaOverlay.PayloadWidth mismatch")
	}
	if ov.OutEdgePayloadCopy(outStart, cbuf[:]) {
		t.Fatal("tombstoned base edge still succeeded OutEdgePayloadCopy")
	}
	if !ov.OutEdgePayloadCopy(outStart+1, cbuf[:]) || !bytes.Equal(cbuf[:24], p24) {
		t.Fatal("live base OutEdgePayloadCopy failed after base.Close()")
	}
	if !ov.InEdgePayloadCopy(inStart, cbuf[:]) || !bytes.Equal(cbuf[:24], p24) {
		t.Fatal("live base InEdgePayloadCopy failed after base.Close()")
	}

	ovOut0 := collect(ov, true, 0, EdgeTypeMaskOf(1), UnknownDay)
	if len(ovOut0) != 1 || !bytes.Equal(ovOut0[0].p, p8Updated) {
		t.Fatalf("ov Out(0, type=1) = %+v, want %q", ovOut0, p8Updated)
	}
	ovIn3 := collect(ov, false, 3, EdgeTypeMaskOf(77), 10)
	if len(ovIn3) != 1 || ovIn3[0].e.Target != 1 || !bytes.Equal(ovIn3[0].p, p6) {
		t.Fatalf("ov In(3, type=77) = %+v", ovIn3)
	}
}
