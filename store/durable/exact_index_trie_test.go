package durable

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
)

func compileTestExactIndexes(tb testing.TB, specsList [][]string) []*store.ExactIndex {
	tb.Helper()
	out := make([]*store.ExactIndex, len(specsList))
	for i, specs := range specsList {
		def := store.IndexDefinition{
			Name:  fmt.Sprintf("idx_%d", i),
			Paths: specs,
		}
		exact, err := store.CompileExactIndex(def)
		if err != nil {
			tb.Fatalf("CompileExactIndex(%v): %v", specs, err)
		}
		out[i] = exact
	}
	return out
}

func makeExactTrieSpecs() [][]string {
	// 10 overlapping composite + nested JSONB + RFC 6901 escaped indexes.
	return [][]string{
		{"/a"},
		{"/a", "/b"},
		{"/a", "/b", "/c"},
		{"/a", "/b", "/meta/region"},
		{"/meta/region"},
		{"/meta/region", "/payload/user/tier"},
		{"/payload/user/tier"},
		{"/esc/a~1b"},
		{"/esc/c~0d"},
		{"/a", "/esc/a~1b", "/items/0"},
	}
}

func makeExactTrieDocs(n int) [][]byte {
	docs := make([][]byte, n)
	regions := []string{"us-east-1", "eu-central-1", "ap-south-1", "us-west-2"}
	tiers := []string{"free", "pro", "enterprise"}
	for i := range n {
		switch i % 6 {
		case 0:
			// Full document with all indexed paths present.
			docs[i] = fmt.Appendf(nil,
				`{"a":%d,"b":"grp-%d","c":true,"noise":"ignored-payload-%d","meta":{"region":%q,"ver":1},"payload":{"user":{"tier":%q,"id":%d}},"esc":{"a/b":"slash-%d","c~d":%d},"items":[%d,%d]}`,
				i%17, i%5, i, regions[i%4], tiers[i%3], i*3, i%7, i*11, i*13, i+1)
		case 1:
			// Missing trailing /c and /meta/region (tests truncated leading-prefix parity).
			docs[i] = fmt.Appendf(nil,
				`{"a":%d,"b":"grp-%d","payload":{"user":{"tier":%q}},"esc":{"c~d":null},"items":[%d]}`,
				i%17, i%5, tiers[i%3], i*13)
		case 2:
			// Explicit nulls and scientific-notation numbers.
			docs[i] = fmt.Appendf(nil,
				`{"a":1.0e2,"b":null,"c":false,"meta":{"region":null},"payload":{"user":{"tier":"pro"}},"esc":{"a/b":"x\\y","c~d":42},"items":[0]}`)
		case 3:
			// Non-scalar container in trailing column /b (must truncate prefix to /a).
			docs[i] = fmt.Appendf(nil,
				`{"a":%d,"b":{"nested":1},"c":true,"meta":{"region":"us-east-1"},"items":[]}`, i%9)
		case 4:
			// JSON-escaped object key ("a\/b" -> "a/b").
			docs[i] = fmt.Appendf(nil,
				`{"a":%d,"b":"k","c":true,"meta":{"region":"eu-central-1"},"esc":{"a\/b":"escaped-%d","c\u007ed":9},"items":[7,8]}`,
				i%13, i)
		default:
			// Missing leading /a (must emit present=false for indexes led by /a).
			docs[i] = fmt.Appendf(nil,
				`{"other":1,"meta":{"region":"ap-south-1"},"payload":{"user":{"tier":"free"}}}`)
		}
	}
	return docs
}

func TestExactIndexPlanParityAndEdgeCases(t *testing.T) {
	indexes := compileTestExactIndexes(t, makeExactTrieSpecs())
	plan, err := CompileExactIndexPlan(indexes)
	if err != nil {
		t.Fatalf("CompileExactIndexPlan: %v", err)
	}
	t.Logf("compiled %d indexes -> %d unique cols, %d shared DAG nodes (vs %d naive components)",
		plan.IndexCount(), plan.ColCount(), plan.DAGNodeCount(), func() int {
			s := 0
			for _, ex := range indexes {
				s += int(ex.N)
			}
			return s
		}())
	if plan.DAGNodeCount() >= 20 {
		t.Fatalf("expected shared-prefix DAG deduplication, got %d nodes", plan.DAGNodeCount())
	}

	docs := makeExactTrieDocs(256)
	var sc ExactTermScratch
	var refComps [store.MaxIndexColumns]storeio.IndexTermComponent
	var refKey [storeio.IndexTermMaxKeyBytes]byte

	// 1. Single-document byte-for-byte parity vs appendPrimaryExactDocumentTerm.
	for di, raw := range docs {
		mask, err := plan.ExtractFieldsInto(raw, &sc.extractSc)
		if err != nil {
			t.Fatalf("doc %d ExtractFieldsInto: %v", di, err)
		}
		sc.resetForPlan(plan, mask)
		for idxID, exact := range indexes {
			got, gotOK, err := plan.EncodeIndexTermInto(idxID, &sc.extractSc, &sc)
			if err != nil {
				t.Fatalf("doc %d idx %d plan error: %v", di, idxID, err)
			}
			want, wantOK, refErr := appendPrimaryExactDocumentTerm(refKey[:0], refComps[:], exact, raw)
			if refErr != nil {
				t.Fatalf("doc %d idx %d ref error: %v", di, idxID, refErr)
			}
			if gotOK != wantOK || (wantOK && !bytes.Equal(got, want)) {
				t.Fatalf("doc %d idx %d parity mismatch: got (%v,%x) want (%v,%x) doc=%s",
					di, idxID, gotOK, got, wantOK, want, raw)
			}
		}
	}

	// 2. PlanMutationInto parity: INSERT, unchanged UPDATE, partial UPDATE, DELETE.
	type delta struct {
		idxID int
		term  []byte
		add   bool
	}
	runRef := func(oldRaw, newRaw []byte, found, deleting bool) []delta {
		var out []delta
		for idxID, exact := range indexes {
			var ot, nt []byte
			var op, np bool
			if found {
				ot, op, err = appendPrimaryExactDocumentTerm(refKey[:0], refComps[:], exact, oldRaw)
				if err != nil {
					t.Fatal(err)
				}
				ot = append([]byte(nil), ot...)
			}
			if !deleting {
				nt, np, err = appendPrimaryExactDocumentTerm(refKey[:0], refComps[:], exact, newRaw)
				if err != nil {
					t.Fatal(err)
				}
				nt = append([]byte(nil), nt...)
			}
			if op && np && bytes.Equal(ot, nt) {
				continue
			}
			if op {
				out = append(out, delta{idxID, ot, false})
			}
			if np {
				out = append(out, delta{idxID, nt, true})
			}
		}
		return out
	}
	runPlan := func(oldRaw, newRaw []byte, found, deleting bool) ([]delta, int) {
		var out []delta
		eval, err := plan.PlanMutationInto(oldRaw, newRaw, found, deleting, &sc, func(idxID int, term []byte, add bool) error {
			out = append(out, delta{idxID, append([]byte(nil), term...), add})
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		return out, eval
	}
	assertDeltasEqual := func(label string, got, want []delta) {
		t.Helper()
		if len(got) != len(want) {
			t.Fatalf("%s delta count mismatch: got %d want %d", label, len(got), len(want))
		}
		for i := range got {
			if got[i].idxID != want[i].idxID || got[i].add != want[i].add || !bytes.Equal(got[i].term, want[i].term) {
				t.Fatalf("%s delta %d mismatch: got %+v want %+v", label, i, got[i], want[i])
			}
		}
	}

	// INSERT
	gotIns, _ := runPlan(nil, docs[0], false, false)
	assertDeltasEqual("INSERT", gotIns, runRef(nil, docs[0], false, false))
	// Unchanged UPDATE (must evaluate 0 indexes!)
	gotSame, evalSame := runPlan(docs[0], docs[0], true, false)
	if evalSame != 0 || len(gotSame) != 0 {
		t.Fatalf("unchanged UPDATE evaluated %d indexes / %d deltas, want 0/0", evalSame, len(gotSame))
	}
	// Partial UPDATE touching ONLY /meta/region (must skip indexes not referencing /meta/region!).
	oldDoc := docs[0]
	newDoc := bytes.Replace(oldDoc, []byte(`"us-east-1"`), []byte(`"ap-southeast-2"`), 1)
	gotPart, evalPart := runPlan(oldDoc, newDoc, true, false)
	if evalPart != 3 {
		t.Fatalf("partial /meta/region UPDATE evaluated %d indexes, want exactly 3", evalPart)
	}
	assertDeltasEqual("PARTIAL_UPDATE", gotPart, runRef(oldDoc, newDoc, true, false))
	// DELETE
	gotDel, _ := runPlan(docs[0], nil, true, true)
	assertDeltasEqual("DELETE", gotDel, runRef(docs[0], nil, true, true))

	// 3. 256-row leaf derivation parity.
	var gotLeaf, wantLeaf []delta
	if err := plan.DeriveLeafTermsInto(docs, &sc, func(rowIdx, idxID int, term []byte) error {
		gotLeaf = append(gotLeaf, delta{idxID, append([]byte(nil), term...), true})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for _, raw := range docs {
		for idxID, exact := range indexes {
			term, ok, err := appendPrimaryExactDocumentTerm(refKey[:0], refComps[:], exact, raw)
			if err != nil {
				t.Fatal(err)
			}
			if ok {
				wantLeaf = append(wantLeaf, delta{idxID, append([]byte(nil), term...), true})
			}
		}
	}
	assertDeltasEqual("LEAF_256", gotLeaf, wantLeaf)

	// 4. Fail-closed validation checks.
	if _, err := parseRFC6901Tokens("no_slash"); err == nil {
		t.Fatal("expected error for pointer without leading slash")
	}
	if _, err := parseRFC6901Tokens("/bad~2escape"); err == nil {
		t.Fatal("expected error for invalid ~2 RFC 6901 escape")
	}
	if _, err := parseRFC6901Tokens("/trailing~"); err == nil {
		t.Fatal("expected error for trailing tilde escape")
	}
	if _, err := plan.ExtractFieldsInto([]byte(`{"a":1`), &sc.extractSc); err == nil {
		t.Fatal("expected error for truncated JSON")
	}
	if _, err := plan.ExtractFieldsInto([]byte(`{"a":1} trailing`), &sc.extractSc); err == nil {
		t.Fatal("expected error for trailing garbage JSON")
	}
	// >64 unique leaf paths must fail closed.
	overSpecs := make([][]string, MaxExactTrieCols+1)
	for i := range overSpecs {
		overSpecs[i] = []string{fmt.Sprintf("/col_%02d", i)}
	}
	if _, err := CompileExactIndexPlan(compileTestExactIndexes(t, overSpecs)); err != ErrExactPlanTooManyCols {
		t.Fatalf("expected ErrExactPlanTooManyCols, got %v", err)
	}
}

func TestExactIndexPlanZeroAllocsWarm(t *testing.T) {
	indexes := compileTestExactIndexes(t, makeExactTrieSpecs())
	plan, err := CompileExactIndexPlan(indexes)
	if err != nil {
		t.Fatal(err)
	}
	docs := makeExactTrieDocs(256)
	oldDoc := docs[0]
	partDoc := bytes.Replace(oldDoc, []byte(`"us-east-1"`), []byte(`"ap-southeast-2"`), 1)
	var sc ExactTermScratch
	emitNoOp := func(int, []byte, bool) error { return nil }
	emitLeafNoOp := func(int, int, []byte) error { return nil }

	for _, tc := range []struct {
		name string
		fn   func()
	}{
		{"ExtractFieldsInto", func() { _, _ = plan.ExtractFieldsInto(oldDoc, &sc.extractSc) }},
		{"PlanMutation_INSERT", func() { _, _ = plan.PlanMutationInto(nil, oldDoc, false, false, &sc, emitNoOp) }},
		{"PlanMutation_Unchanged", func() { _, _ = plan.PlanMutationInto(oldDoc, oldDoc, true, false, &sc, emitNoOp) }},
		{"PlanMutation_Partial", func() { _, _ = plan.PlanMutationInto(oldDoc, partDoc, true, false, &sc, emitNoOp) }},
		{"DeriveLeaf_256", func() { _ = plan.DeriveLeafTermsInto(docs, &sc, emitLeafNoOp) }},
	} {
		for range 5 {
			tc.fn()
		}
		if allocs := alloctest.PerRun(50, tc.fn); allocs != 0 {
			t.Fatalf("%s warm allocs = %.2f, want 0.00", tc.name, allocs)
		}
	}
}

func BenchmarkExactIndexPlanVsBaseline(b *testing.B) {
	indexes := compileTestExactIndexes(b, makeExactTrieSpecs())
	plan, err := CompileExactIndexPlan(indexes)
	if err != nil {
		b.Fatal(err)
	}
	docs := makeExactTrieDocs(256)
	oldDoc := docs[0]
	partDoc := bytes.Replace(oldDoc, []byte(`"us-east-1"`), []byte(`"ap-southeast-2"`), 1)
	var sc ExactTermScratch
	var refComps [store.MaxIndexColumns]storeio.IndexTermComponent
	var refOld, refNew [storeio.IndexTermMaxKeyBytes]byte
	emitNoOp := func(int, []byte, bool) error { return nil }
	emitLeafNoOp := func(int, int, []byte) error { return nil }

	baselineMut := func(oldRaw, newRaw []byte, found bool) {
		for _, exact := range indexes {
			var ot, nt []byte
			var op, np bool
			if found {
				ot, op, _ = appendPrimaryExactDocumentTerm(refOld[:0], refComps[:], exact, oldRaw)
			}
			nt, np, _ = appendPrimaryExactDocumentTerm(refNew[:0], refComps[:], exact, newRaw)
			if op && np && bytes.Equal(ot, nt) {
				continue
			}
		}
	}

	b.Run("INSERT_Baseline", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			baselineMut(nil, oldDoc, false)
		}
	})
	b.Run("INSERT_TrieDAG", func(b *testing.B) {
		_, _ = plan.PlanMutationInto(nil, oldDoc, false, false, &sc, emitNoOp)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			_, _ = plan.PlanMutationInto(nil, oldDoc, false, false, &sc, emitNoOp)
		}
	})
	b.Run("PartialUPDATE_Baseline", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			baselineMut(oldDoc, partDoc, true)
		}
	})
	b.Run("PartialUPDATE_TrieDAG", func(b *testing.B) {
		_, _ = plan.PlanMutationInto(oldDoc, partDoc, true, false, &sc, emitNoOp)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			_, _ = plan.PlanMutationInto(oldDoc, partDoc, true, false, &sc, emitNoOp)
		}
	})
	b.Run("UnchangedUPDATE_Baseline", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			baselineMut(oldDoc, oldDoc, true)
		}
	})
	b.Run("UnchangedUPDATE_TrieDAG", func(b *testing.B) {
		_, _ = plan.PlanMutationInto(oldDoc, oldDoc, true, false, &sc, emitNoOp)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			_, _ = plan.PlanMutationInto(oldDoc, oldDoc, true, false, &sc, emitNoOp)
		}
	})
	b.Run("DeriveLeaf256_Baseline", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			for _, raw := range docs {
				for _, exact := range indexes {
					_, _, _ = appendPrimaryExactDocumentTerm(refNew[:0], refComps[:], exact, raw)
				}
			}
		}
	})
	b.Run("DeriveLeaf256_TrieDAG", func(b *testing.B) {
		_ = plan.DeriveLeafTermsInto(docs, &sc, emitLeafNoOp)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			_ = plan.DeriveLeafTermsInto(docs, &sc, emitLeafNoOp)
		}
	})
}

func makeFlatCompositeSpecs(count int) [][]string {
	all := [][]string{
		{"/a"},
		{"/a", "/b"},
		{"/a", "/b", "/c"},
		{"/grp"},
		{"/grp", "/tag"},
		{"/a", "/grp"},
		{"/tag", "/c"},
		{"/a", "/tag"},
	}
	return all[:count]
}

func TestExactIndexPlanTypedColumnsParityAndFailClosed(t *testing.T) {
	// Nested plan must report IsFlatOnly()==false and fail closed cleanly.
	nestedPlan, err := CompileExactIndexPlan(compileTestExactIndexes(t, makeExactTrieSpecs()))
	if err != nil {
		t.Fatalf("compile nested: %v", err)
	}
	if nestedPlan.IsFlatOnly() {
		t.Fatal("expected nestedPlan.IsFlatOnly() == false")
	}
	var sc ExactTermScratch
	if ok, err := nestedPlan.EncodeFromTypedColumnsInto(
		[]ExactTypedColumn{{Name: "a", Kind: ExactTypedInt64, I64: 1}}, &sc, nil,
	); ok || err != nil {
		t.Fatalf("nested EncodeFromTypedColumnsInto = (%v, %v), want (false, nil)", ok, err)
	}

	type typedCase struct {
		name string
		doc  string
		cols []ExactTypedColumn
	}
	escStr := "a\"b\\c\n\t\r\b\f\x00café🚀"
	escJSON, _ := json.Marshal(escStr)
	cases := []typedCase{
		{
			name: "full_mixed_types",
			doc:  fmt.Sprintf(`{"a":100,"b":"grp-1","c":true,"grp":42,"tag":%s}`, escJSON),
			cols: []ExactTypedColumn{
				{Name: "a", Kind: ExactTypedInt64, I64: 100},
				{Name: "b", Kind: ExactTypedText, Text: "grp-1"},
				{Name: "c", Kind: ExactTypedBool, Bool: true},
				{Name: "grp", Kind: ExactTypedInt64, I64: 42},
				{Name: "tag", Kind: ExactTypedText, Text: escStr},
			},
		},
		{
			name: "float_equiv_100",
			doc:  `{"a":1.0e2,"b":"","c":false,"grp":-1.25e-5,"tag":"bytes-val"}`,
			cols: []ExactTypedColumn{
				{Name: "a", Kind: ExactTypedFloat64, F64: 100.0},
				{Name: "b", Kind: ExactTypedText, Text: ""},
				{Name: "c", Kind: ExactTypedBool, Bool: false},
				{Name: "grp", Kind: ExactTypedFloat64, F64: -1.25e-5},
				{Name: "tag", Kind: ExactTypedBytes, Bytes: []byte("bytes-val")},
			},
		},
		{
			name: "int64_extremes_and_zero",
			doc:  fmt.Sprintf(`{"a":%d,"b":%d,"c":0,"grp":-0.0,"tag":null}`, int64(math.MinInt64), int64(math.MaxInt64)),
			cols: []ExactTypedColumn{
				{Name: "a", Kind: ExactTypedInt64, I64: math.MinInt64},
				{Name: "b", Kind: ExactTypedInt64, I64: math.MaxInt64},
				{Name: "c", Kind: ExactTypedInt64, I64: 0},
				{Name: "grp", Kind: ExactTypedFloat64, F64: math.Copysign(0, -1)},
				{Name: "tag", Kind: ExactTypedNull},
			},
		},
		{
			name: "missing_trailing_cols_and_unindexed",
			doc:  `{"a":7,"noise":"ignored","tag":"only-tag"}`,
			cols: []ExactTypedColumn{
				{Name: "a", Kind: ExactTypedInt64, I64: 7},
				{Name: "noise", Kind: ExactTypedText, Text: "ignored"},
				{Name: "tag", Kind: ExactTypedText, Text: "only-tag"},
			},
		},
		{
			name: "duplicate_col_last_wins",
			doc:  `{"a":1,"a":9,"b":"first","b":"second"}`,
			cols: []ExactTypedColumn{
				{Name: "a", Kind: ExactTypedInt64, I64: 1},
				{Name: "a", Kind: ExactTypedInt64, I64: 9},
				{Name: "b", Kind: ExactTypedText, Text: "first"},
				{Name: "b", Kind: ExactTypedText, Text: "second"},
			},
		},
		{
			name: "null_and_pi",
			doc:  `{"a":null,"b":3.141592653589793,"c":true,"grp":null}`,
			cols: []ExactTypedColumn{
				{Name: "a", Kind: ExactTypedNull},
				{Name: "b", Kind: ExactTypedFloat64, F64: math.Pi},
				{Name: "c", Kind: ExactTypedBool, Bool: true},
				{Name: "grp", Kind: ExactTypedNull},
			},
		},
	}

	var refComps [store.MaxIndexColumns]storeio.IndexTermComponent
	var refKey [storeio.IndexTermMaxKeyBytes]byte
	for _, nIdx := range []int{1, 4, 8} {
		indexes := compileTestExactIndexes(t, makeFlatCompositeSpecs(nIdx))
		plan, err := CompileExactIndexPlan(indexes)
		if err != nil {
			t.Fatalf("compile %d: %v", nIdx, err)
		}
		if !plan.IsFlatOnly() {
			t.Fatalf("expected flat plan for %d indexes", nIdx)
		}
		for _, tc := range cases {
			typedTerms := make(map[int][]byte)
			ok, err := plan.EncodeFromTypedColumnsInto(tc.cols, &sc, func(idxID int, term []byte) error {
				typedTerms[idxID] = append([]byte(nil), term...)
				return nil
			})
			if err != nil || !ok {
				t.Fatalf("idx=%d case=%s EncodeFromTypedColumnsInto ok=%v err=%v", nIdx, tc.name, ok, err)
			}
			// Compare against both ExtractFieldsInto+EncodeIndexTermInto AND appendPrimaryExactDocumentTerm.
			raw := []byte(tc.doc)
			mask, err := plan.ExtractFieldsInto(raw, &sc.extractSc)
			if err != nil {
				t.Fatalf("idx=%d case=%s ExtractFieldsInto: %v", nIdx, tc.name, err)
			}
			sc.resetForPlan(plan, mask)
			for idxID, exact := range indexes {
				trieTerm, trieOK, err := plan.EncodeIndexTermInto(idxID, &sc.extractSc, &sc)
				if err != nil {
					t.Fatalf("idx=%d case=%s trie error: %v", nIdx, tc.name, err)
				}
				refTerm, refOK, refErr := appendPrimaryExactDocumentTerm(refKey[:0], refComps[:], exact, raw)
				if refErr != nil {
					t.Fatalf("idx=%d case=%s ref error: %v", nIdx, tc.name, refErr)
				}
				gotTerm, gotOK := typedTerms[idxID]
				if gotOK != refOK || gotOK != trieOK || !bytes.Equal(gotTerm, refTerm) || !bytes.Equal(gotTerm, trieTerm) {
					t.Fatalf("idx=%d case=%s index=%d mismatch:\n  typed=(%v,%x)\n  trie =(%v,%x)\n  ref  =(%v,%x)",
						nIdx, tc.name, idxID, gotOK, gotTerm, trieOK, trieTerm, refOK, refTerm)
				}
			}

			// Verify PlanMutationInto with pendingTypedActive matches JSON INSERT parity.
			mutTyped := make(map[int][]byte)
			mutJSON := make(map[int][]byte)
			sc.pendingTyped = tc.cols
			sc.pendingTypedActive = true
			_, err = plan.PlanMutationInto(nil, raw, false, false, &sc, func(idxID int, term []byte, add bool) error {
				if !add {
					t.Fatalf("unexpected delete on insert")
				}
				mutTyped[idxID] = append([]byte(nil), term...)
				return nil
			})
			sc.pendingTyped = nil
			sc.pendingTypedActive = false
			if err != nil {
				t.Fatalf("idx=%d case=%s PlanMutationInto typed: %v", nIdx, tc.name, err)
			}
			_, err = plan.PlanMutationInto(nil, raw, false, false, &sc, func(idxID int, term []byte, add bool) error {
				mutJSON[idxID] = append([]byte(nil), term...)
				return nil
			})
			if err != nil {
				t.Fatalf("idx=%d case=%s PlanMutationInto json: %v", nIdx, tc.name, err)
			}
			if len(mutTyped) != len(mutJSON) {
				t.Fatalf("idx=%d case=%s mut count mismatch: typed=%d json=%d", nIdx, tc.name, len(mutTyped), len(mutJSON))
			}
			for id, want := range mutJSON {
				if !bytes.Equal(mutTyped[id], want) {
					t.Fatalf("idx=%d case=%s id=%d mut mismatch: got=%x want=%x", nIdx, tc.name, id, mutTyped[id], want)
				}
			}
		}

		// Fail-closed cases on flat plan.
		for _, bad := range [][]ExactTypedColumn{
			{{Name: "a", Kind: ExactTypedFloat64, F64: math.NaN()}},
			{{Name: "a", Kind: ExactTypedFloat64, F64: math.Inf(1)}},
			{{Name: "a", Kind: ExactTypedFloat64, F64: math.Inf(-1)}},
			{{Name: "a", Kind: ExactTypedText, Text: string([]byte{0xff, 0xfe})}},
			{{Name: "a", Kind: ExactTypedBytes, Bytes: []byte{0xc3, 0x28}}},
			{{Name: "a", Kind: ExactTypedKind(99)}},
		} {
			if ok, err := plan.EncodeFromTypedColumnsInto(bad, &sc, nil); ok || err != nil {
				t.Fatalf("expected fail-closed (false, nil) for %+v, got (%v, %v)", bad, ok, err)
			}
		}
	}
}

func TestExactIndexPlanTypedColumnsZeroAllocsWarm(t *testing.T) {
	cols := []ExactTypedColumn{
		{Name: "a", Kind: ExactTypedInt64, I64: 10042},
		{Name: "b", Kind: ExactTypedText, Text: "group-alpha"},
		{Name: "c", Kind: ExactTypedBool, Bool: true},
		{Name: "grp", Kind: ExactTypedInt64, I64: 7},
		{Name: "tag", Kind: ExactTypedText, Text: "distributed-consensus"},
	}
	var sc ExactTermScratch
	var sink int
	emit := func(_ int, term []byte) error {
		sink += len(term)
		return nil
	}
	for _, nIdx := range []int{1, 4, 8} {
		plan, err := CompileExactIndexPlan(compileTestExactIndexes(t, makeFlatCompositeSpecs(nIdx)))
		if err != nil {
			t.Fatal(err)
		}
		if ok, err := plan.EncodeFromTypedColumnsInto(cols, &sc, emit); !ok || err != nil {
			t.Fatalf("warmup idx=%d ok=%v err=%v", nIdx, ok, err)
		}
		allocs := alloctest.PerRun(200, func() {
			if ok, err := plan.EncodeFromTypedColumnsInto(cols, &sc, emit); !ok || err != nil {
				t.Fatalf("run idx=%d ok=%v err=%v", nIdx, ok, err)
			}
		})
		if allocs != 0 {
			t.Fatalf("idx=%d EncodeFromTypedColumnsInto allocs = %.2f, want 0", nIdx, allocs)
		}
	}
	_ = sink
}

func BenchmarkExactIndexPlanTypedVsJSON(b *testing.B) {
	doc := []byte(`{"a":10042,"b":"group-alpha","c":true,"grp":7,"tag":"distributed-consensus","noise":"ignored-payload-123456"}`)
	cols := []ExactTypedColumn{
		{Name: "a", Kind: ExactTypedInt64, I64: 10042},
		{Name: "b", Kind: ExactTypedText, Text: "group-alpha"},
		{Name: "c", Kind: ExactTypedBool, Bool: true},
		{Name: "grp", Kind: ExactTypedInt64, I64: 7},
		{Name: "tag", Kind: ExactTypedText, Text: "distributed-consensus"},
		{Name: "noise", Kind: ExactTypedText, Text: "ignored-payload-123456"},
	}
	var sink int
	emit := func(_ int, term []byte) error {
		sink += len(term)
		return nil
	}
	emitMut := func(_ int, term []byte, _ bool) error {
		sink += len(term)
		return nil
	}
	for _, nIdx := range []int{1, 4, 8} {
		indexes := compileTestExactIndexes(b, makeFlatCompositeSpecs(nIdx))
		plan, err := CompileExactIndexPlan(indexes)
		if err != nil {
			b.Fatal(err)
		}
		var sc ExactTermScratch
		b.Run(fmt.Sprintf("Indexes=%d/Mode=TypedDAG", nIdx), func(b *testing.B) {
			_, _ = plan.EncodeFromTypedColumnsInto(cols, &sc, emit)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				_, _ = plan.EncodeFromTypedColumnsInto(cols, &sc, emit)
			}
			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "ops/s")
		})
		b.Run(fmt.Sprintf("Indexes=%d/Mode=JSONTrie", nIdx), func(b *testing.B) {
			_, _ = plan.PlanMutationInto(nil, doc, false, false, &sc, emitMut)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				_, _ = plan.PlanMutationInto(nil, doc, false, false, &sc, emitMut)
			}
			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "ops/s")
		})
	}
	_ = sink
}
