package delta

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
)

func TestDeltaStackLifecycleAndLatestWins(t *testing.T) {
	dir := t.TempDir()

	// Empty stack (0 deltas).
	emptySt, err := OpenStack(nil, WithExpectedBaseGen(50))
	if err != nil {
		t.Fatalf("OpenStack(nil): %v", err)
	}
	if emptySt.Len() != 0 || emptySt.BaseGen() != 50 || emptySt.LiveDeltaDocCount() != 0 || emptySt.ShadowedBaseCount() != 0 {
		t.Fatalf("unexpected empty stack state: len=%d gen=%d live=%d shadow=%d",
			emptySt.Len(), emptySt.BaseGen(), emptySt.LiveDeltaDocCount(), emptySt.ShadowedBaseCount())
	}
	if emptySt.IsBaseShadowed(1) || emptySt.IsDeltaDocShadowed(0, 0) {
		t.Fatal("empty stack reported shadowed")
	}
	if _, _, found := emptySt.LookupExternalID(1); found {
		t.Fatal("empty stack unexpectedly found extID")
	}
	if added, shadowed := emptySt.TermDFDelta("alpha"); added != 0 || shadowed != 0 {
		t.Fatalf("empty stack TermDFDelta = (%d, %d), want (0, 0)", added, shadowed)
	}
	if err := emptySt.Close(); err != nil {
		t.Fatalf("empty stack Close: %v", err)
	}

	// Build 4 stacked deltas on BaseGen=100, DeltaSeq=1,2,3,4.
	// D0 (seq=1):
	//   shadow base: {5, 10}
	//   shadowedDF:  alpha:1, beta:1
	//   docs:
	//     local 0: ext=1001, tokens=10, terms={alpha:2, beta:1}, payload="d0-1001"
	//     local 1: ext=1002, tokens=20, terms={alpha:1, gamma:3}, payload="d0-1002"
	//     local 2: ext=1003, tokens=30, terms={beta:2}, payload="d0-1003"
	p0 := filepath.Join(dir, "d0.vdelta")
	b0, _ := NewBuilder(100, 1, BuilderConfig{SourceTag: "daily", MinOrdinal: 1000})
	_ = b0.ShadowBaseOrdinal(5)
	_ = b0.ShadowBaseOrdinal(10)
	_ = b0.RecordShadowedTermDF("alpha", 1)
	_ = b0.RecordShadowedTermDF("beta", 1)
	_ = b0.AddDoc(DeltaDocInput{ExternalID: 1001, TokenCount: 10, Payload: []byte("d0-1001"), Terms: []TermFreq{{Term: "alpha", TF: 2}, {Term: "beta", TF: 1}}})
	_ = b0.AddDoc(DeltaDocInput{ExternalID: 1002, TokenCount: 20, Payload: []byte("d0-1002"), Terms: []TermFreq{{Term: "alpha", TF: 1}, {Term: "gamma", TF: 3}}})
	_ = b0.AddDoc(DeltaDocInput{ExternalID: 1003, TokenCount: 30, Payload: []byte("d0-1003"), Terms: []TermFreq{{Term: "beta", TF: 2}}})
	if _, err := b0.WriteFile(p0); err != nil {
		t.Fatalf("write d0: %v", err)
	}

	// D1 (seq=2):
	//   shadow base: {20} (disjoint from D0's {5, 10} -> union={5,10,20}, count=3)
	//   tombstone ext: {1002, 9999} (shadows D0 local 1, plus base-only ext 9999)
	//   shadowedDF: alpha:2
	//   docs:
	//     local 0: ext=1001 (supersedes D0 local 0!), tokens=12, terms={beta:4, delta:1}, payload="d1-1001"
	p1 := filepath.Join(dir, "d1.vdelta")
	b1, _ := NewBuilder(100, 2, BuilderConfig{SourceTag: "daily", MinOrdinal: 2000})
	_ = b1.ShadowBaseOrdinal(20)
	_ = b1.TombstoneExternalID(1002)
	_ = b1.TombstoneExternalID(9999)
	_ = b1.RecordShadowedTermDF("alpha", 2)
	_ = b1.AddDoc(DeltaDocInput{ExternalID: 1001, TokenCount: 12, Payload: []byte("d1-1001"), Terms: []TermFreq{{Term: "beta", TF: 4}, {Term: "delta", TF: 1}}})
	if _, err := b1.WriteFile(p1); err != nil {
		t.Fatalf("write d1: %v", err)
	}

	// D2 (seq=3):
	//   tombstone ext: {1003} (shadows D0 local 2!)
	//   docs:
	//     local 0: ext=1004, tokens=40, terms={alpha:5}, payload="d2-1004"
	p2 := filepath.Join(dir, "d2.vdelta")
	b2, _ := NewBuilder(100, 3, BuilderConfig{SourceTag: "daily", MinOrdinal: 3000})
	_ = b2.TombstoneExternalID(1003)
	_ = b2.AddDoc(DeltaDocInput{ExternalID: 1004, TokenCount: 40, Payload: []byte("d2-1004"), Terms: []TermFreq{{Term: "alpha", TF: 5}}})
	if _, err := b2.WriteFile(p2); err != nil {
		t.Fatalf("write d2: %v", err)
	}

	// D3 (seq=4):
	//   resurrects ext=1002 (tombstoned in D1!)
	//   docs:
	//     local 0: ext=1002, tokens=25, terms={gamma:2, omega:1}, payload="d3-1002"
	p3 := filepath.Join(dir, "d3.vdelta")
	b3, _ := NewBuilder(100, 4, BuilderConfig{SourceTag: "daily", MinOrdinal: 4000})
	_ = b3.AddDoc(DeltaDocInput{ExternalID: 1002, TokenCount: 25, Payload: []byte("d3-1002"), Terms: []TermFreq{{Term: "gamma", TF: 2}, {Term: "omega", TF: 1}}})
	if _, err := b3.WriteFile(p3); err != nil {
		t.Fatalf("write d3: %v", err)
	}

	st, err := OpenStack([]string{p0, p1, p2, p3}, WithExpectedBaseGen(100))
	if err != nil {
		t.Fatalf("OpenStack: %v", err)
	}
	defer func() { _ = st.Close() }()

	if st.Len() != 4 || st.BaseGen() != 100 {
		t.Fatalf("stack len=%d baseGen=%d, want 4, 100", st.Len(), st.BaseGen())
	}
	// Union of shadowed base ordinals: {5, 10, 20} -> 3 unique.
	if st.ShadowedBaseCount() != 3 {
		t.Fatalf("ShadowedBaseCount = %d, want 3", st.ShadowedBaseCount())
	}
	for _, ord := range []uint32{5, 10, 20} {
		if !st.IsBaseShadowed(ord) {
			t.Fatalf("IsBaseShadowed(%d) = false, want true", ord)
		}
	}
	if st.IsBaseShadowed(6) || st.IsBaseShadowed(19) {
		t.Fatal("IsBaseShadowed unexpected hit")
	}

	// Live docs: D1(0)=1001(12 tok), D2(0)=1004(40 tok), D3(0)=1002(25 tok) => 3 live docs, 77 tokens.
	// Shadowed docs: D0(0), D0(1), D0(2) all shadowed!
	if st.LiveDeltaDocCount() != 3 {
		t.Fatalf("LiveDeltaDocCount = %d, want 3", st.LiveDeltaDocCount())
	}
	if st.LiveTotalTokens() != 77 {
		t.Fatalf("LiveTotalTokens = %d, want 77", st.LiveTotalTokens())
	}
	for localOrd := uint32(0); localOrd < 3; localOrd++ {
		if !st.IsDeltaDocShadowed(0, localOrd) {
			t.Fatalf("D0 localOrd %d should be shadowed", localOrd)
		}
	}
	for _, live := range [][2]int{{1, 0}, {2, 0}, {3, 0}} {
		if st.IsDeltaDocShadowed(live[0], uint32(live[1])) {
			t.Fatalf("D%d localOrd %d should be live", live[0], live[1])
		}
	}

	// ExternalID lookup (latest delta wins, tombstones hide deleted docs, resurrections work).
	if di, lo, ok := st.LookupExternalID(1001); !ok || di != 1 || lo != 0 {
		t.Fatalf("LookupExternalID(1001) = (%d,%d,%v), want (1,0,true)", di, lo, ok)
	}
	if di, lo, ok := st.LookupExternalID(1002); !ok || di != 3 || lo != 0 {
		t.Fatalf("LookupExternalID(1002) = (%d,%d,%v), want (3,0,true)", di, lo, ok)
	}
	if _, _, ok := st.LookupExternalID(1003); ok {
		t.Fatal("LookupExternalID(1003) should be false (tombstoned in D2)")
	}
	if di, lo, ok := st.LookupExternalID(1004); !ok || di != 2 || lo != 0 {
		t.Fatalf("LookupExternalID(1004) = (%d,%d,%v), want (2,0,true)", di, lo, ok)
	}
	if _, _, ok := st.LookupExternalID(9999); ok {
		t.Fatal("LookupExternalID(9999) should be false (tombstoned base-only)")
	}
	if !st.IsExternalIDTombstoned(1003) || !st.IsExternalIDTombstoned(9999) {
		t.Fatal("expected 1003 and 9999 to be tombstoned")
	}
	if st.IsExternalIDTombstoned(1002) || st.IsExternalIDTombstoned(1004) {
		t.Fatal("resurrected 1002 and live 1004 must not be tombstoned")
	}
	if !st.IsBaseExternalIDShadowed(1001) || !st.IsBaseExternalIDShadowed(1003) || !st.IsBaseExternalIDShadowed(9999) {
		t.Fatal("expected 1001, 1003, 9999 base docs to be shadowed")
	}
	if st.IsBaseExternalIDShadowed(77777) {
		t.Fatal("unexpected base external ID shadow for untouched ID")
	}

	// DocPayloadInto on DeltaStack.
	buf := make([]byte, 0, 32)
	gotP, ok := st.DocPayloadInto(1, 0, buf)
	if !ok || string(gotP) != "d1-1001" {
		t.Fatalf("DocPayloadInto(1, 0) = %q, %v", gotP, ok)
	}
	gotSlice, ok := st.DocPayloadSlice(3, 0)
	if !ok || string(gotSlice) != "d3-1002" {
		t.Fatalf("DocPayloadSlice(3, 0) = %q, %v", gotSlice, ok)
	}

	// ForEachLivePosting & TermDFDelta exact agreement across EVERY term!
	type livePost struct {
		d  int
		lo uint32
		tf uint32
	}
	checkTerm := func(term string, wantPosts []livePost, wantShadowed uint32) {
		t.Helper()
		var got []livePost
		st.ForEachLivePosting(term, func(deltaIdx int, localOrd, tf uint32) bool {
			got = append(got, livePost{deltaIdx, localOrd, tf})
			return true
		})
		if fmt.Sprint(got) != fmt.Sprint(wantPosts) {
			t.Fatalf("ForEachLivePosting(%q) = %v, want %v", term, got, wantPosts)
		}
		added, shadowed := st.TermDFDelta(term)
		if added != uint32(len(wantPosts)) || shadowed != wantShadowed {
			t.Fatalf("TermDFDelta(%q) = (added=%d, shadowed=%d), want (%d, %d)",
				term, added, shadowed, len(wantPosts), wantShadowed)
		}
	}

	// alpha: D0 had 2 docs (both shadowed!), D2 has 1 live doc (local 0, tf=5). Shadowed base DF: 1+2=3.
	checkTerm("alpha", []livePost{{2, 0, 5}}, 3)
	// beta: D0 had 2 docs (both shadowed!), D1 has 1 live doc (local 0, tf=4). Shadowed base DF: 1.
	checkTerm("beta", []livePost{{1, 0, 4}}, 1)
	// gamma: D0 had 1 doc (shadowed!), D3 has 1 live doc (local 0, tf=2). Shadowed base DF: 0.
	checkTerm("gamma", []livePost{{3, 0, 2}}, 0)
	// delta: D1 has 1 live doc (local 0, tf=1).
	checkTerm("delta", []livePost{{1, 0, 1}}, 0)
	// omega: D3 has 1 live doc (local 0, tf=1).
	checkTerm("omega", []livePost{{3, 0, 1}}, 0)
	// missing term: 0, 0.
	checkTerm("absent", nil, 0)

	// Stack error enforcement: non-monotonic DeltaSeq and mismatched BaseGen.
	if _, err := OpenStack([]string{p1, p0}); !errors.Is(err, ErrInvalidStack) || !errors.Is(err, ErrInvalidDeltaSeq) {
		t.Fatalf("decreasing DeltaSeq err = %v, want ErrInvalidStack+ErrInvalidDeltaSeq", err)
	}
	if _, err := OpenStack([]string{p0, p0}); !errors.Is(err, ErrInvalidStack) || !errors.Is(err, ErrInvalidDeltaSeq) {
		t.Fatalf("duplicate DeltaSeq err = %v, want ErrInvalidStack+ErrInvalidDeltaSeq", err)
	}

	pOtherGen := filepath.Join(dir, "othergen.vdelta")
	bOther, _ := NewBuilder(200, 5, BuilderConfig{})
	if _, err := bOther.WriteFile(pOtherGen); err != nil {
		t.Fatalf("write othergen: %v", err)
	}
	if _, err := OpenStack([]string{p0, pOtherGen}); !errors.Is(err, ErrInvalidStack) || !errors.Is(err, ErrBaseGenMismatch) {
		t.Fatalf("mismatched BaseGen err = %v, want ErrInvalidStack+ErrBaseGenMismatch", err)
	}
}

func TestConcurrentReadsAndCloseRaceFree(t *testing.T) {
	dir := t.TempDir()
	p0 := filepath.Join(dir, "race0.vdelta")
	p1 := filepath.Join(dir, "race1.vdelta")

	b0, _ := NewBuilder(1, 1, BuilderConfig{MinOrdinal: 1000, VectorDim: 4, QuantKind: QuantSQ8})
	for i := uint32(0); i < 64; i++ {
		_ = b0.ShadowBaseOrdinal(i * 3)
		_ = b0.AddDoc(DeltaDocInput{
			ExternalID: uint64(i + 1),
			TokenCount: 10,
			Payload:    []byte("concurrent-payload"),
			Terms:      []TermFreq{{Term: "shared", TF: 2}},
			Vector:     []float32{float32(i), -1, 2, 3},
		})
	}
	if _, err := b0.WriteFile(p0); err != nil {
		t.Fatalf("write p0: %v", err)
	}

	b1, _ := NewBuilder(1, 2, BuilderConfig{MinOrdinal: 2000, VectorDim: 4, QuantKind: QuantSQ8})
	for i := uint32(0); i < 16; i++ {
		_ = b1.AddDoc(DeltaDocInput{
			ExternalID: uint64(i + 1), // overwrite first 16 docs
			TokenCount: 12,
			Payload:    []byte("updated-payload"),
			Terms:      []TermFreq{{Term: "shared", TF: 3}},
			Vector:     []float32{1, 2, 3, float32(i)},
		})
	}
	if _, err := b1.WriteFile(p1); err != nil {
		t.Fatalf("write p1: %v", err)
	}

	// Segment concurrent read + Close.
	seg, err := Open(p0)
	if err != nil {
		t.Fatalf("Open p0: %v", err)
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			buf := make([]byte, 32)
			vbuf := make([]float32, 4)
			for j := 0; j < 200; j++ {
				_ = seg.IsShadowed(uint32(j % 128))
				_, _ = seg.LookupExternalID(uint64(j%64 + 1))
				_, _ = seg.DocPayloadInto(uint32(j%64), buf)
				_, _ = seg.VectorFloat32Into(uint32(j%64), vbuf)
				seg.ForEachPosting("shared", func(uint32, uint32) bool { return j%5 != 0 })
			}
		}()
	}
	runtime.Gosched()
	if err := seg.Close(); err != nil {
		t.Fatalf("seg.Close: %v", err)
	}
	wg.Wait()

	// DeltaStack concurrent read + Close.
	st, err := OpenStack([]string{p0, p1})
	if err != nil {
		t.Fatalf("OpenStack: %v", err)
	}
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			buf := make([]byte, 32)
			for j := 0; j < 200; j++ {
				_ = st.IsBaseShadowed(uint32(j % 128))
				_ = st.IsDeltaDocShadowed(0, uint32(j%64))
				_, _, _ = st.LookupExternalID(uint64(j%64 + 1))
				_, _ = st.DocPayloadInto(0, uint32(j%64), buf)
				_, _ = st.TermDFDelta("shared")
				st.ForEachLivePosting("shared", func(int, uint32, uint32) bool { return j%7 != 0 })
			}
		}()
	}
	runtime.Gosched()
	if err := st.Close(); err != nil {
		t.Fatalf("st.Close: %v", err)
	}
	wg.Wait()
	if err := st.Close(); err != nil {
		t.Fatalf("st.Close idempotent: %v", err)
	}
}

func TestAccessorsOptionsNilAndPostCloseSafety(t *testing.T) {
	// QuantKind.String coverage.
	if QuantNone.String() != "none" || QuantFloat32.String() != "float32" || QuantSQ8.String() != "sq8" || !strings.HasPrefix(QuantKind(7).String(), "unknown") {
		t.Fatalf("unexpected QuantKind.String outputs")
	}

	raw, _ := makeRichFloat32Delta(t, 42, 10)

	// OpenOption mismatch enforcement + WithPanicOnFault(false).
	if _, err := OpenBytes(raw, WithExpectedBaseGen(99)); !errors.Is(err, ErrBaseGenMismatch) {
		t.Fatalf("WithExpectedBaseGen mismatch = %v, want ErrBaseGenMismatch", err)
	}
	if _, err := OpenBytes(raw, WithExpectedSourceTag("wrong-tag")); !errors.Is(err, ErrSourceTagMismatch) {
		t.Fatalf("WithExpectedSourceTag mismatch = %v, want ErrSourceTagMismatch", err)
	}
	if _, err := Open(filepath.Join(t.TempDir(), "does-not-exist.vdelta")); err == nil {
		t.Fatal("Open missing file unexpectedly succeeded")
	}
	bFail, _ := NewBuilder(1, 1, BuilderConfig{})
	if _, err := bFail.WriteFile(filepath.Join(t.TempDir(), "no-such-dir", "x.vdelta")); err == nil {
		t.Fatal("WriteFile into missing dir unexpectedly succeeded")
	}

	seg, err := OpenBytes(raw, WithPanicOnFault(false))
	if err != nil {
		t.Fatalf("OpenBytes(WithPanicOnFault(false)): %v", err)
	}
	hdr := seg.Header()
	if hdr.BaseGen != 42 || hdr.DeltaSeq != 10 || hdr.SourceTag() != "feed-primary" {
		t.Fatalf("seg.Header() mismatch: %+v", hdr)
	}
	if err := seg.VerifyIntegrity(); err != nil {
		t.Fatalf("VerifyIntegrity without panicOnFault: %v", err)
	}
	if err := seg.WithFaultGuard(nil); err != nil {
		t.Fatalf("WithFaultGuard(nil) = %v, want nil", err)
	}
	if ext, ok := seg.TombstonedExternalIDAt(0); !ok || ext != 0xdeadbeef0001 {
		t.Fatalf("TombstonedExternalIDAt(0) = (0x%x, %v)", ext, ok)
	}
	if term, df, ok := seg.TermEntry(0); !ok || string(term) != "alpha" || df != 2 {
		t.Fatalf("TermEntry(0) = (%q, %d, %v)", term, df, ok)
	}
	if term, df, ok := seg.ShadowedTermDFEntry(0); !ok || string(term) != "alpha" || df != 3 {
		t.Fatalf("ShadowedTermDFEntry(0) = (%q, %d, %v)", term, df, ok)
	}

	// Early-stop callbacks on Segment iterators.
	stopCount := 0
	seg.ForEachShadowedBaseOrdinal(func(uint32) bool { stopCount++; return false })
	seg.ForEachTombstonedExternalID(func(uint64) bool { stopCount++; return false })
	seg.ForEachTerm(func([]byte, uint32) bool { stopCount++; return false })
	seg.ForEachPosting("alpha", func(uint32, uint32) bool { stopCount++; return false })
	seg.ForEachShadowedTermDF(func([]byte, uint32) bool { stopCount++; return false })
	if stopCount != 5 {
		t.Fatalf("early-stop iterator count = %d, want 5", stopCount)
	}

	// Post-close fail-closed behavior on Segment.
	if err := seg.Close(); err != nil {
		t.Fatalf("seg.Close: %v", err)
	}
	if err := seg.VerifyIntegrity(); !errors.Is(err, ErrClosed) {
		t.Fatalf("post-close VerifyIntegrity = %v, want ErrClosed", err)
	}
	if err := seg.WithFaultGuard(nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("post-close WithFaultGuard(nil) = %v, want ErrClosed", err)
	}
	if seg.IsShadowed(12) || seg.IsExternalIDShadowed(0xdeadbeef0001) || seg.TermDF("alpha") != 0 || seg.ShadowedTermDF("alpha") != 0 {
		t.Fatal("post-close Segment read unexpectedly returned truthy")
	}
	if _, ok := seg.Doc(0); ok {
		t.Fatal("post-close Doc unexpectedly succeeded")
	}
	if _, ok := seg.LookupExternalID(101); ok {
		t.Fatal("post-close LookupExternalID unexpectedly succeeded")
	}
	if _, ok := seg.DocPayloadInto(0, nil); ok {
		t.Fatal("post-close DocPayloadInto unexpectedly succeeded")
	}
	if _, ok := seg.DocPayloadSlice(0); ok {
		t.Fatal("post-close DocPayloadSlice unexpectedly succeeded")
	}
	if _, ok := seg.VectorRawBytes(0); ok {
		t.Fatal("post-close VectorRawBytes unexpectedly succeeded")
	}
	if _, ok := seg.VectorFloat32Into(0, nil); ok {
		t.Fatal("post-close VectorFloat32Into unexpectedly succeeded")
	}

	// Nil Segment receiver safety.
	var nilSeg *Segment
	if !nilSeg.Closed() || nilSeg.Close() != nil || nilSeg.Header() != (Header{}) ||
		nilSeg.BaseGen() != 0 || nilSeg.DeltaSeq() != 0 || nilSeg.SourceTag() != "" ||
		nilSeg.MinOrdinal() != 0 || nilSeg.DocCount() != 0 || nilSeg.TombstoneCount() != 0 ||
		nilSeg.ShadowedBaseCount() != 0 || nilSeg.TombstonedExternalIDCount() != 0 ||
		nilSeg.TotalTokens() != 0 || nilSeg.TermCount() != 0 || nilSeg.ShadowedTermDFCount() != 0 ||
		nilSeg.VectorCount() != 0 || nilSeg.VectorBlockInfo() != (VectorBlockInfo{}) {
		t.Fatal("nil Segment accessors returned unexpected values")
	}

	// OpenStackBytes empty + error + dense ForEachShadowedBaseOrdinal + Segment/Doc/Closed.
	emptyBytesSt, err := OpenStackBytes(nil, WithExpectedBaseGen(123))
	if err != nil || emptyBytesSt.BaseGen() != 123 || emptyBytesSt.Closed() {
		t.Fatalf("OpenStackBytes(nil): err=%v gen=%d", err, emptyBytesSt.BaseGen())
	}
	_ = emptyBytesSt.Close()

	if _, err := OpenStackBytes([][]byte{raw, []byte("corrupt")}); !errors.Is(err, ErrCorruptDelta) {
		t.Fatalf("OpenStackBytes corrupt = %v, want ErrCorruptDelta", err)
	}

	st, err := OpenStackBytes([][]byte{raw})
	if err != nil {
		t.Fatalf("OpenStackBytes valid: %v", err)
	}
	if st.Closed() {
		t.Fatal("DeltaStack unexpectedly closed")
	}
	sv, ok := st.Segment(0)
	if !ok || !sv.Valid() || sv.BaseGen() != 42 || sv.DeltaSeq() != 10 || sv.SourceTag() != "feed-primary" ||
		sv.MinOrdinal() != 1000 || sv.DocCount() != 3 || sv.TombstoneCount() != 9 ||
		sv.ShadowedBaseCount() != 6 || sv.TombstonedExternalIDCount() != 3 || sv.TotalTokens() != 45 ||
		sv.TermCount() != 5 || sv.ShadowedTermDFCount() != 2 || sv.VectorCount() != 2 ||
		sv.Header().BaseGen != 42 || sv.VectorBlockInfo().VectorDim != 4 ||
		!sv.IsShadowed(12) || !sv.IsExternalIDShadowed(0xdeadbeef0001) ||
		sv.TermDF("alpha") != 2 || sv.ShadowedTermDF("alpha") != 3 {
		t.Fatal("SegmentView read methods returned unexpected values")
	}
	if err := sv.VerifyIntegrity(); err != nil {
		t.Fatalf("SegmentView.VerifyIntegrity: %v", err)
	}
	if err := sv.WithFaultGuard(func() error {
		if _, ok := sv.Doc(0); !ok {
			return errors.New("doc 0 miss")
		}
		if _, ok := sv.LookupExternalID(101); !ok {
			return errors.New("ext 101 miss")
		}
		if _, ok := sv.DocPayloadInto(0, nil); !ok {
			return errors.New("payload into miss")
		}
		if _, ok := sv.DocPayloadSlice(0); !ok {
			return errors.New("payload slice miss")
		}
		if _, _, ok := sv.TermEntry(0); !ok {
			return errors.New("term entry miss")
		}
		if _, _, ok := sv.ShadowedTermDFEntry(0); !ok {
			return errors.New("shadowed df entry miss")
		}
		if _, ok := sv.VectorOwnerLocalOrd(0); !ok {
			return errors.New("vec owner miss")
		}
		if _, ok := sv.VectorRawBytes(0); !ok {
			return errors.New("vec raw miss")
		}
		if _, ok := sv.VectorFloat32Into(0, nil); !ok {
			return errors.New("vec f32 miss")
		}
		sv.ForEachTerm(func([]byte, uint32) bool { return false })
		sv.ForEachPosting("alpha", func(uint32, uint32) bool { return false })
		sv.ForEachShadowedTermDF(func([]byte, uint32) bool { return false })
		if ord, ok := sv.ShadowedBaseOrdinalAt(0); !ok || ord != 12 {
			return errors.New("ShadowedBaseOrdinalAt mismatch")
		}
		if ext, ok := sv.TombstonedExternalIDAt(0); !ok || ext != 0xdeadbeef0001 {
			return errors.New("TombstonedExternalIDAt mismatch")
		}
		var baseCnt, tombCnt int
		sv.ForEachShadowedBaseOrdinal(func(uint32) bool { baseCnt++; return true })
		sv.ForEachTombstonedExternalID(func(uint64) bool { tombCnt++; return true })
		if baseCnt != 6 || tombCnt != 3 {
			return fmt.Errorf("SegmentView enumerator counts = (%d,%d), want (6,3)", baseCnt, tombCnt)
		}
		return nil
	}); err != nil {
		t.Fatalf("SegmentView.WithFaultGuard: %v", err)
	}
	var stackTombs []uint64
	st.ForEachTombstonedExternalID(func(extHash uint64) bool {
		stackTombs = append(stackTombs, extHash)
		return true
	})
	if fmt.Sprint(stackTombs) != fmt.Sprint([]uint64{0xdeadbeef0001, 0xdeadbeef0002, 0xdeadbeef0009}) {
		t.Fatalf("DeltaStack.ForEachTombstonedExternalID = %v", stackTombs)
	}
	tombStop := 0
	st.ForEachTombstonedExternalID(func(uint64) bool { tombStop++; return false })
	if tombStop != 1 {
		t.Fatalf("ForEachTombstonedExternalID early stop = %d, want 1", tombStop)
	}
	if _, ok := st.Segment(-1); ok {
		t.Fatal("DeltaStack.Segment(-1) unexpectedly succeeded")
	}
	if _, ok := st.Segment(1); ok {
		t.Fatal("DeltaStack.Segment(1) unexpectedly succeeded")
	}
	if d, ok := st.Doc(0, 0); !ok || d.ExternalID != 101 {
		t.Fatalf("DeltaStack.Doc(0,0) = %+v, %v", d, ok)
	}
	if _, ok := st.Doc(-1, 0); ok {
		t.Fatal("DeltaStack.Doc(-1,0) unexpectedly succeeded")
	}
	var denseOrds []uint32
	st.ForEachShadowedBaseOrdinal(func(ord uint32) bool {
		denseOrds = append(denseOrds, ord)
		return true
	})
	if fmt.Sprint(denseOrds) != "[12 64 65 191 500 999]" {
		t.Fatalf("dense ForEachShadowedBaseOrdinal = %v", denseOrds)
	}
	denseStop := 0
	st.ForEachShadowedBaseOrdinal(func(uint32) bool { denseStop++; return false })
	if denseStop != 1 {
		t.Fatalf("dense early stop = %d, want 1", denseStop)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("st.Close: %v", err)
	}
	if !st.Closed() || st.IsBaseShadowed(12) || st.IsDeltaDocShadowed(0, 0) {
		t.Fatal("post-close DeltaStack unexpectedly active")
	}
	if _, ok := st.Segment(0); ok {
		t.Fatal("post-close DeltaStack.Segment(0) unexpectedly succeeded")
	}
	if err := st.WithFaultGuard(func() error { return nil }); !errors.Is(err, ErrClosed) {
		t.Fatalf("post-close DeltaStack.WithFaultGuard = %v, want ErrClosed", err)
	}
	if _, _, ok := st.LookupExternalID(101); ok {
		t.Fatal("post-close DeltaStack.LookupExternalID unexpectedly hit")
	}
	if added, shadowed := st.TermDFDelta("alpha"); added != 0 || shadowed != 0 {
		t.Fatalf("post-close TermDFDelta = (%d,%d), want (0,0)", added, shadowed)
	}

	// Nil DeltaStack receiver safety.
	var nilSt *DeltaStack
	if !nilSt.Closed() || nilSt.Close() != nil || nilSt.Len() != 0 || nilSt.BaseGen() != 0 ||
		nilSt.LiveDeltaDocCount() != 0 || nilSt.LiveTotalTokens() != 0 || nilSt.ShadowedBaseCount() != 0 {
		t.Fatal("nil DeltaStack accessors returned unexpected values")
	}
}

func TestDeltaStackAndFormatRegressions(t *testing.T) {
	// P0-1: Duplicate shadowed base ordinal across deltas MUST fail with ErrInvalidStack.
	t.Run("p0-1-duplicate-base-ordinal-rejected", func(t *testing.T) {
		b0, _ := NewBuilder(10, 1, BuilderConfig{SourceTag: "s", MinOrdinal: 1000})
		_ = b0.ShadowBaseOrdinal(5)
		_ = b0.RecordShadowedTermDF("alpha", 1)
		_ = b0.AddDoc(DeltaDocInput{ExternalID: 1, Terms: []TermFreq{{Term: "alpha", TF: 1}}})
		r0, _, err := b0.BuildBytes()
		if err != nil {
			t.Fatalf("b0: %v", err)
		}

		b1, _ := NewBuilder(10, 2, BuilderConfig{SourceTag: "s", MinOrdinal: 2000})
		_ = b1.ShadowBaseOrdinal(5) // duplicates D0's shadow of base ordinal 5
		_ = b1.RecordShadowedTermDF("alpha", 1)
		_ = b1.AddDoc(DeltaDocInput{ExternalID: 1, Terms: []TermFreq{{Term: "alpha", TF: 1}}})
		r1, _, err := b1.BuildBytes()
		if err != nil {
			t.Fatalf("b1: %v", err)
		}

		if _, err := OpenStackBytes([][]byte{r0, r1}); !errors.Is(err, ErrInvalidStack) {
			t.Fatalf("duplicate base ordinal shadow err = %v, want ErrInvalidStack", err)
		}
	})

	// P0-1: Redundant re-tombstone without intervening resurrection MUST fail with ErrInvalidStack,
	// whereas valid tombstone -> resurrect -> re-tombstone succeeds with exact TermDFDelta.
	t.Run("p0-1-redundant-tombstone-vs-resurrect-retombstone", func(t *testing.T) {
		b0, _ := NewBuilder(10, 1, BuilderConfig{SourceTag: "s", MinOrdinal: 1000})
		_ = b0.AddDoc(DeltaDocInput{ExternalID: 42, Terms: []TermFreq{{Term: "alpha", TF: 1}}})
		r0, _, _ := b0.BuildBytes()

		b1, _ := NewBuilder(10, 2, BuilderConfig{SourceTag: "s", MinOrdinal: 2000})
		_ = b1.TombstoneExternalID(42)
		r1, _, _ := b1.BuildBytes()

		b2Dup, _ := NewBuilder(10, 3, BuilderConfig{SourceTag: "s", MinOrdinal: 3000})
		_ = b2Dup.TombstoneExternalID(42) // redundant without resurrection!
		r2Dup, _, _ := b2Dup.BuildBytes()

		if _, err := OpenStackBytes([][]byte{r0, r1, r2Dup}); !errors.Is(err, ErrInvalidStack) {
			t.Fatalf("redundant re-tombstone err = %v, want ErrInvalidStack", err)
		}

		// Valid: add (D0) -> tombstone (D1) -> resurrect (D2) -> re-tombstone (D3).
		b2Res, _ := NewBuilder(10, 3, BuilderConfig{SourceTag: "s", MinOrdinal: 3000})
		_ = b2Res.AddDoc(DeltaDocInput{ExternalID: 42, Terms: []TermFreq{{Term: "alpha", TF: 2}, {Term: "beta", TF: 1}}})
		r2Res, _, _ := b2Res.BuildBytes()

		b3Retomb, _ := NewBuilder(10, 4, BuilderConfig{SourceTag: "s", MinOrdinal: 4000})
		_ = b3Retomb.TombstoneExternalID(42)
		r3Retomb, _, _ := b3Retomb.BuildBytes()

		st, err := OpenStackBytes([][]byte{r0, r1, r2Res, r3Retomb})
		if err != nil {
			t.Fatalf("valid resurrect -> re-tombstone failed: %v", err)
		}
		defer func() { _ = st.Close() }()

		if st.LiveDeltaDocCount() != 0 {
			t.Fatalf("LiveDeltaDocCount = %d, want 0", st.LiveDeltaDocCount())
		}
		if !st.IsExternalIDTombstoned(42) {
			t.Fatal("expected ExternalID 42 tombstoned after D3")
		}
		if added, shadowed := st.TermDFDelta("alpha"); added != 0 || shadowed != 0 {
			t.Fatalf("TermDFDelta(alpha) = (%d,%d), want (0,0)", added, shadowed)
		}
		if added, shadowed := st.TermDFDelta("beta"); added != 0 || shadowed != 0 {
			t.Fatalf("TermDFDelta(beta) = (%d,%d), want (0,0)", added, shadowed)
		}
	})

	// P1-3: Cross-delta GlobalOrdinal collision and base-shadow collision rejected in DeltaStack.
	t.Run("p1-3-stack-global-ordinal-uniqueness-and-base-disjointness", func(t *testing.T) {
		b0, _ := NewBuilder(10, 1, BuilderConfig{SourceTag: "s", MinOrdinal: 1000})
		_ = b0.ShadowBaseOrdinal(50)
		_ = b0.AddDoc(DeltaDocInput{ExternalID: 1}) // GlobalOrdinal=1000
		r0, _, _ := b0.BuildBytes()

		// Colliding live GlobalOrdinal=1000 with different ExternalID=2.
		b1Dup, _ := NewBuilder(10, 2, BuilderConfig{SourceTag: "s", MinOrdinal: 1000})
		_ = b1Dup.AddDoc(DeltaDocInput{ExternalID: 2}) // GlobalOrdinal=1000!
		r1Dup, _, _ := b1Dup.BuildBytes()
		if _, err := OpenStackBytes([][]byte{r0, r1Dup}); !errors.Is(err, ErrInvalidStack) {
			t.Fatalf("duplicate live GlobalOrdinal err = %v, want ErrInvalidStack", err)
		}

		// Live delta doc GlobalOrdinal=50 colliding with D0's ShadowBaseOrdinal(50).
		b1BaseCol, _ := NewBuilder(10, 2, BuilderConfig{SourceTag: "s", MinOrdinal: 50})
		_ = b1BaseCol.AddDoc(DeltaDocInput{ExternalID: 2}) // GlobalOrdinal=50!
		r1BaseCol, _, _ := b1BaseCol.BuildBytes()
		if _, err := OpenStackBytes([][]byte{r0, r1BaseCol}); !errors.Is(err, ErrInvalidStack) {
			t.Fatalf("live GlobalOrdinal colliding with base shadow err = %v, want ErrInvalidStack", err)
		}
	})

	// P1-4: SQ8 extreme span > MaxFloat32 rejected; max finite span [0, MaxFloat32] dequantizes finitely in float64; -0.0 normalized.
	t.Run("p1-4-sq8-span-guard-and-float64-dequant", func(t *testing.T) {
		b, _ := NewBuilder(1, 1, BuilderConfig{VectorDim: 2, QuantKind: QuantSQ8})
		if err := b.AddDoc(DeltaDocInput{
			ExternalID: 1,
			Vector:     []float32{-math.MaxFloat32, math.MaxFloat32},
		}); !errors.Is(err, ErrNonFiniteFloat) || !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("SQ8 span > MaxFloat32 err = %v, want ErrNonFiniteFloat+ErrInvalidInput", err)
		}

		// Max valid span [0, MaxFloat32] + negative zero input must succeed and dequantize finitely.
		negZero := float32(math.Copysign(0, -1))
		if err := b.AddDoc(DeltaDocInput{
			ExternalID: 2,
			Vector:     []float32{negZero, math.MaxFloat32},
		}); err != nil {
			t.Fatalf("SQ8 valid max span AddDoc: %v", err)
		}
		if err := b.AddDoc(DeltaDocInput{
			ExternalID: 3,
			Vector:     []float32{negZero, negZero},
		}); err != nil {
			t.Fatalf("SQ8 -0.0 constant AddDoc: %v", err)
		}
		raw, _, err := b.BuildBytes()
		if err != nil {
			t.Fatalf("BuildBytes SQ8: %v", err)
		}
		seg, err := OpenBytes(raw)
		if err != nil {
			t.Fatalf("OpenBytes SQ8: %v", err)
		}
		defer func() { _ = seg.Close() }()

		dst := make([]float32, 2)
		v0, ok := seg.VectorFloat32Into(0, dst)
		if !ok || !isFiniteFloat32(v0[0]) || !isFiniteFloat32(v0[1]) {
			t.Fatalf("VectorFloat32Into(0) non-finite: %v (ok=%v)", v0, ok)
		}
		_, min1, scale1, ok := seg.VectorSQ8(1)
		if !ok || isNegZeroFloat32(min1) || isNegZeroFloat32(scale1) {
			t.Fatalf("SQ8 -0.0 not normalized: min=%08x scale=%08x", math.Float32bits(min1), math.Float32bits(scale1))
		}
	})

	// P2-2, P2-3, P2-4: WriteFile no-clobber (os.ErrExist), ErrDurabilityUnknown, and SweepOrphanTemps.
	t.Run("p2-2-p2-3-p2-4-immutable-publish-durability-and-sweep", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "immutable.vdelta")

		b1, _ := NewBuilder(1, 1, BuilderConfig{})
		sum1, err := b1.WriteFile(path)
		if err != nil {
			t.Fatalf("first WriteFile: %v", err)
		}
		origBytes, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("ReadFile orig: %v", err)
		}

		// Second WriteFile to the same path MUST fail with os.ErrExist without clobbering.
		b2, _ := NewBuilder(1, 2, BuilderConfig{})
		_ = b2.AddDoc(DeltaDocInput{ExternalID: 777, Payload: []byte("clobber-attempt")})
		if _, err := b2.WriteFile(path); !errors.Is(err, os.ErrExist) {
			t.Fatalf("second WriteFile err = %v, want os.ErrExist", err)
		}
		afterBytes, err := os.ReadFile(path)
		if err != nil || !bytes.Equal(origBytes, afterBytes) {
			t.Fatal("immutable target file was modified on failed duplicate WriteFile")
		}
		_ = sum1

		// Simulated syncDir failure wraps ErrDurabilityUnknown and returns valid summary.
		origSync := syncDirFunc
		syncDirFunc = func(string) error { return errors.New("injected fsync failure") }
		defer func() { syncDirFunc = origSync }()

		path2 := filepath.Join(dir, "durability.vdelta")
		sum2, err := b2.WriteFile(path2)
		if !errors.Is(err, ErrDurabilityUnknown) {
			t.Fatalf("WriteFile with failed syncDir err = %v, want ErrDurabilityUnknown", err)
		}
		if sum2.DocCount != 1 || sum2.SizeBytes <= 0 || sum2.SHA256 == "" {
			t.Fatalf("expected valid summary alongside ErrDurabilityUnknown, got %+v", sum2)
		}
		if _, statErr := os.Stat(path2); statErr != nil {
			t.Fatalf("expected published file to exist after ErrDurabilityUnknown: %v", statErr)
		}
		syncDirFunc = origSync

		// SweepOrphanTemps removes regular TempPrefix files, keeps real files & subdirectories.
		orphan1 := filepath.Join(dir, TempPrefix+"deadbeef1")
		orphan2 := filepath.Join(dir, TempPrefix+"deadbeef2")
		subDir := filepath.Join(dir, TempPrefix+"subdir")
		if err := os.WriteFile(orphan1, []byte("partial"), 0o600); err != nil {
			t.Fatalf("write orphan1: %v", err)
		}
		if err := os.WriteFile(orphan2, []byte("partial"), 0o600); err != nil {
			t.Fatalf("write orphan2: %v", err)
		}
		if err := os.Mkdir(subDir, 0o700); err != nil {
			t.Fatalf("mkdir subdir: %v", err)
		}
		removed, err := SweepOrphanTemps(dir)
		if err != nil || removed != 2 {
			t.Fatalf("SweepOrphanTemps = (%d, %v), want (2, nil)", removed, err)
		}
		if _, err := os.Stat(orphan1); !errors.Is(err, os.ErrNotExist) {
			t.Fatal("orphan1 was not removed")
		}
		if _, err := os.Stat(path); err != nil {
			t.Fatal("real segment was erroneously removed by sweep")
		}
		if _, err := os.Stat(subDir); err != nil {
			t.Fatal("temp-prefixed directory was erroneously removed by sweep")
		}
		if _, err := SweepOrphanTemps(""); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("SweepOrphanTemps empty dir = %v, want ErrInvalidConfig", err)
		}
	})

	// P2-5: Builder enforces Section 5 DF bound.
	t.Run("p2-5-builder-section5-bound", func(t *testing.T) {
		bEmpty, _ := NewBuilder(1, 1, BuilderConfig{})
		_ = bEmpty.RecordShadowedTermDF("alpha", 1)
		if _, _, err := bEmpty.BuildBytes(); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("Section 5 on empty delta err = %v, want ErrInvalidInput", err)
		}
		_ = bEmpty.ShadowBaseOrdinal(1)
		_ = bEmpty.RecordShadowedTermDF("alpha", 5) // total 6 > maxPossible 1
		if _, _, err := bEmpty.BuildBytes(); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("Section 5 exceeding maxPossible err = %v, want ErrInvalidInput", err)
		}
	})

	// P2-7 & P2-8: Random process hash seed and cross-segment QuantKind / VectorDim / SourceTag consistency.
	t.Run("p2-7-p2-8-seed-and-stack-consistency", func(t *testing.T) {
		if processHashSeed == 0 {
			t.Fatal("expected non-zero processHashSeed")
		}

		bA, _ := NewBuilder(5, 1, BuilderConfig{SourceTag: "src-a", MinOrdinal: 100, VectorDim: 4, QuantKind: QuantFloat32})
		_ = bA.AddDoc(DeltaDocInput{ExternalID: 1, Vector: []float32{1, 2, 3, 4}})
		rawA, _, _ := bA.BuildBytes()

		// Mismatched SourceTag rejected by default, allowed with WithAllowMixedSourceTags(true).
		bTagB, _ := NewBuilder(5, 2, BuilderConfig{SourceTag: "src-b", MinOrdinal: 200, VectorDim: 4, QuantKind: QuantFloat32})
		_ = bTagB.AddDoc(DeltaDocInput{ExternalID: 2, Vector: []float32{1, 2, 3, 4}})
		rawTagB, _, _ := bTagB.BuildBytes()

		if _, err := OpenStackBytes([][]byte{rawA, rawTagB}); !errors.Is(err, ErrInvalidStack) || !errors.Is(err, ErrSourceTagMismatch) {
			t.Fatalf("mixed SourceTag default err = %v, want ErrInvalidStack+ErrSourceTagMismatch", err)
		}
		stMixed, err := OpenStackBytes([][]byte{rawA, rawTagB}, WithAllowMixedSourceTags(true))
		if err != nil {
			t.Fatalf("WithAllowMixedSourceTags(true) failed: %v", err)
		}
		_ = stMixed.Close()

		// Mismatched VectorDim rejected.
		bDim8, _ := NewBuilder(5, 2, BuilderConfig{SourceTag: "src-a", MinOrdinal: 200, VectorDim: 8, QuantKind: QuantFloat32})
		_ = bDim8.AddDoc(DeltaDocInput{ExternalID: 2, Vector: []float32{1, 2, 3, 4, 5, 6, 7, 8}})
		rawDim8, _, _ := bDim8.BuildBytes()
		if _, err := OpenStackBytes([][]byte{rawA, rawDim8}); !errors.Is(err, ErrInvalidStack) || !errors.Is(err, ErrVectorDimMismatch) {
			t.Fatalf("mismatched VectorDim err = %v, want ErrInvalidStack+ErrVectorDimMismatch", err)
		}

		// Mismatched QuantKind rejected.
		bSQ8, _ := NewBuilder(5, 2, BuilderConfig{SourceTag: "src-a", MinOrdinal: 200, VectorDim: 4, QuantKind: QuantSQ8})
		_ = bSQ8.AddDoc(DeltaDocInput{ExternalID: 2, Vector: []float32{1, 2, 3, 4}})
		rawSQ8, _, _ := bSQ8.BuildBytes()
		if _, err := OpenStackBytes([][]byte{rawA, rawSQ8}); !errors.Is(err, ErrInvalidStack) {
			t.Fatalf("mismatched QuantKind err = %v, want ErrInvalidStack", err)
		}
	})
}
