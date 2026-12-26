package query

import (
	"bytes"
	"testing"
)

func BenchmarkColLikeCompile(b *testing.B) {
	var l colLike
	const pattern = "prefix%middle-one%middle-two%suffix"
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		l.compile(pattern)
		if len(l.parts) != 4 {
			b.Fatal("unexpected parts len")
		}
	}
}

func BenchmarkColExprEqualLike(b *testing.B) {
	var e1, e2 colExpr
	e1.op = colOpLike
	e2.op = colOpLike
	e1.like.compile("alpha%beta%gamma%delta%epsilon")
	e2.like.compile("alpha%beta%gamma%delta%epsilon")
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if !e1.equal(&e2) {
			b.Fatal("expected equal")
		}
	}
}

func BenchmarkColExprEvalFoldASCII(b *testing.B) {
	dict := []colString{
		{text: []byte("Hello-World")},
		{text: []byte("vibedb-storage-engine")},
		{text: []byte("ALREADY_UPPER")},
		{text: []byte("already_lower")},
		{text: []byte("MixedCase_Value_0123456789")},
	}
	ints := make([]int64, 64)
	for i := range ints {
		ints[i] = int64(i % len(dict))
	}
	x := colVec{ints: ints, dict: dict}
	var e colExpr
	e.op = colOpUpper
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		out := e.evalFold(len(ints), &x)
		if len(out.dict) != len(dict) {
			b.Fatal("unexpected dict len")
		}
	}
}

func TestColExprBufferOverwriteNoAliasing(t *testing.T) {
	// Verify evalFold produces exact upper/lower results for ASCII and non-ASCII,
	// and does not corrupt previously returned values across source buffer changes
	// once copied or evaluated sequentially.
	src1 := []byte("AbCdEf-123")
	src2 := []byte("ALREADY_UP")
	src3 := []byte("café-Straße")
	x := colVec{
		ints: []int64{0, 1, 2},
		dict: []colString{{text: src1}, {text: src2}, {text: src3}},
	}
	var upper colExpr
	upper.op = colOpUpper
	out := upper.evalFold(3, &x)
	want := []string{"ABCDEF-123", "ALREADY_UP", "CAFÉ-STRAßE"}
	for i, w := range want {
		if got := string(out.dict[i].text); got != w {
			t.Fatalf("upper[%d] = %q, want %q", i, got, w)
		}
	}
	// Overwrite src1 after folding; folded output for src1 must stay intact.
	for i := range src1 {
		src1[i] = 'z'
	}
	if got := string(out.dict[0].text); got != "ABCDEF-123" {
		t.Fatalf("folded output aliased mutable src1: got %q, want ABCDEF-123", got)
	}

	// Verify second evalFold overwrites scratch cleanly with new lengths (longer/shorter)
	// and never leaks stale bytes from the first call.
	x2 := colVec{
		ints: []int64{0, 1},
		dict: []colString{{text: []byte("tiny")}, {text: []byte("a-much-longer-mixed-case-string-0123456789abcdefghijklmnopqrstuvwxyz")}},
	}
	out2 := upper.evalFold(2, &x2)
	if !bytes.Equal(out2.dict[0].text, []byte("TINY")) {
		t.Fatalf("second upper[0] = %q, want TINY", out2.dict[0].text)
	}
	if !bytes.Equal(out2.dict[1].text, []byte("A-MUCH-LONGER-MIXED-CASE-STRING-0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ")) {
		t.Fatalf("second upper[1] = %q", out2.dict[1].text)
	}

	// Verify colLike.compile + match + equal edge cases including empty parts and '%'.
	var l1, l2, l3 colLike
	l1.compile("a%b%c")
	l2.compile("a%b%c")
	l3.compile("a%bc")
	var e1, e2, e3 colExpr
	e1.op, e2.op, e3.op = colOpLike, colOpLike, colOpLike
	e1.like, e2.like, e3.like = l1, l2, l3
	if !e1.equal(&e2) {
		t.Fatal("expected e1 == e2")
	}
	if e1.equal(&e3) {
		t.Fatal("expected e1 != e3")
	}
	if !l1.match([]byte("a-1-b-2-c")) || l1.match([]byte("a-1-c-2-b")) {
		t.Fatal("unexpected colLike.match result")
	}
	// Edge case: parts with literal '%' joining identically to bytes.Join semantics.
	eA := colExpr{op: colOpLike, like: colLike{parts: [][]byte{[]byte("a%b"), []byte("c")}}}
	eB := colExpr{op: colOpLike, like: colLike{parts: [][]byte{[]byte("a"), []byte("b%c")}}}
	if !eA.equal(&eB) {
		t.Fatal("expected equal under bytes.Join('%') semantics")
	}
	eC := colExpr{op: colOpLike, like: colLike{parts: [][]byte{[]byte("a"), []byte("b")}}}
	eD := colExpr{op: colOpLike, like: colLike{parts: [][]byte{[]byte("a"), []byte("bc")}}}
	if eC.equal(&eD) {
		t.Fatal("expected eC != eD")
	}
}
