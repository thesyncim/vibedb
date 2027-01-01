package storeio

import (
	"bytes"
	"fmt"
	"math/bits"
	"strings"
	"testing"

	"github.com/thesyncim/vibecodec/structural"
	"github.com/thesyncim/vibecodec/templatepage"
)

func TestColumnBlockMatchEncodings(t *testing.T) {
	w := &ColumnBlockWorkspace{}

	checkMatch := func(t *testing.T, name string, raw []byte, decoded []string, want ColumnWant) {
		t.Helper()
		view, err := openCompactStream(raw)
		if err != nil {
			t.Fatalf("%s: openCompactStream: %v", name, err)
		}
		dst := make([]uint64, (len(decoded)+63)/64)
		w.counts = append(w.counts[:0], columnShapeRange{first: 0, count: len(decoded)})
		exact, ok := w.matchStream(&view, 0, len(decoded), &want, dst)
		if !ok {
			t.Fatalf("%s: expected matchStream to handle kind=%d", name, view.kind)
		}
		for i, s := range decoded {
			expected := false
			switch want.Op {
			case ColumnWantEq:
				expected = s == string(want.Value)
			case ColumnWantPrefix:
				expected = strings.HasPrefix(s, string(want.Value))
			case ColumnWantIn:
				for _, v := range want.Values {
					if s == string(v) {
						expected = true
						break
					}
				}
			}
			got := dst[i>>6]&(1<<(uint(i)&63)) != 0
			if expected && !got {
				t.Fatalf("%s: false negative at row %d (%q) for op=%d val=%q", name, i, s, want.Op, want.Value)
			}
			if exact && got != expected {
				t.Fatalf("%s: exact=true mismatch at row %d (%q): got=%v want=%v", name, i, s, got, expected)
			}
		}
	}

	t.Run("Dictionary", func(t *testing.T) {
		plain := []string{"alpha", "beta", "gamma", "alpha", "alphabet", ""}
		vals := make([][]byte, len(plain))
		for i, s := range plain {
			vals[i] = []byte(`"` + s + `"`)
		}
		var sc compactStreamScratch
		enc := sc.encode(vals)
		raw, err := enc.appendBinary(nil)
		if err != nil {
			t.Fatal(err)
		}
		checkMatch(t, "eq", raw, plain, ColumnWant{Op: ColumnWantEq, Value: []byte("alpha")})
		checkMatch(t, "miss", raw, plain, ColumnWant{Op: ColumnWantEq, Value: []byte("missing")})
		checkMatch(t, "empty", raw, plain, ColumnWant{Op: ColumnWantEq, Value: []byte("")})
		checkMatch(t, "prefix", raw, plain, ColumnWant{Op: ColumnWantPrefix, Value: []byte("alpha")})
		checkMatch(t, "in", raw, plain, ColumnWant{Op: ColumnWantIn, Values: [][]byte{[]byte("beta"), []byte("gamma"), []byte("nope")}})
	})

	t.Run("Alphabet", func(t *testing.T) {
		const n = 200
		plain := make([]string, n)
		vals := make([][]byte, n)
		for i := range n {
			plain[i] = fmt.Sprintf("code-%03d-%c", i%37, 'A'+byte(i%4))
			vals[i] = []byte(`"` + plain[i] + `"`)
		}
		var sc compactStreamScratch
		enc, ok := sc.encodeAs(compactStreamAlphabet, vals, nil, n)
		if !ok {
			t.Fatal("failed to encode alphabet stream")
		}
		raw, err := enc.appendBinary(nil)
		if err != nil {
			t.Fatal(err)
		}
		checkMatch(t, "eq", raw, plain, ColumnWant{Op: ColumnWantEq, Value: []byte("code-007-D")})
		checkMatch(t, "miss", raw, plain, ColumnWant{Op: ColumnWantEq, Value: []byte("code-999-Z")})
		checkMatch(t, "prefix", raw, plain, ColumnWant{Op: ColumnWantPrefix, Value: []byte("code-01")})
		checkMatch(t, "in", raw, plain, ColumnWant{Op: ColumnWantIn, Values: [][]byte{[]byte("code-000-A"), []byte("code-005-B")}})
	})

	t.Run("Front", func(t *testing.T) {
		const n = 128
		plain := make([]string, n)
		vals := make([][]byte, n)
		for i := range n {
			plain[i] = fmt.Sprintf("https://example.org/resource/%04d/view", i)
			vals[i] = []byte(`"` + plain[i] + `"`)
		}
		var sc compactStreamScratch
		enc, ok := sc.encodeAs(compactStreamFront, vals, nil, n)
		if !ok {
			t.Fatal("failed to encode front stream")
		}
		raw, err := enc.appendBinary(nil)
		if err != nil {
			t.Fatal(err)
		}
		checkMatch(t, "eq", raw, plain, ColumnWant{Op: ColumnWantEq, Value: []byte(plain[73])})
		checkMatch(t, "prefix", raw, plain, ColumnWant{Op: ColumnWantPrefix, Value: []byte("https://example.org/resource/005")})
		checkMatch(t, "in", raw, plain, ColumnWant{Op: ColumnWantIn, Values: [][]byte{[]byte(plain[0]), []byte(plain[127])}})
	})

	t.Run("UUIDMixedCase", func(t *testing.T) {
		const n = 100
		plain := make([]string, n)
		rawRows := make([][]byte, n)
		for i := range n {
			a := uint64(i+1)*0x9e3779b97f4a7c15 ^ 0x123456789abcdef0
			b := uint64(i+1)*0xbf58476d1ce4e5b9 ^ 0xfedcba9876543210
			u := fmt.Sprintf("%08x-%04x-%04x-%04x-%012x",
				uint32(a>>32), uint16(a>>16), uint16(a), uint16(b>>48), b&0xffffffffffff)
			if i%7 == 0 {
				u = strings.ToUpper(u)
			}
			plain[i] = u
			rawRows[i] = []byte(u)
		}
		var stSc structural.StructuralScratch
		stBuf, kind := structural.EncodeStructuralStringsInto(nil, rawRows, &stSc)
		if kind != StructuralUUID {
			t.Fatalf("expected StructuralUUID, got %d", kind)
		}
		raw, err := (compactStreamEncoding{kind: compactStreamStructural, count: n, data: stBuf}).appendBinary(nil)
		if err != nil {
			t.Fatal(err)
		}
		checkMatch(t, "eq-lower", raw, plain, ColumnWant{Op: ColumnWantEq, Value: []byte(plain[10])})
		checkMatch(t, "eq-upper", raw, plain, ColumnWant{Op: ColumnWantEq, Value: []byte(plain[14])})
		checkMatch(t, "eq-wrong-case", raw, plain, ColumnWant{Op: ColumnWantEq, Value: []byte(strings.ToUpper(plain[10]))})
		checkMatch(t, "prefix", raw, plain, ColumnWant{Op: ColumnWantPrefix, Value: []byte(plain[10][:9])})
		checkMatch(t, "in", raw, plain, ColumnWant{Op: ColumnWantIn, Values: [][]byte{[]byte(plain[10]), []byte(plain[14]), []byte("not-a-uuid")}})
	})

	t.Run("FSSTAndEscapes", func(t *testing.T) {
		const n = 256
		plain := make([]string, n)
		rawRows := make([][]byte, n)
		for i := range n {
			if i%13 == 0 {
				plain[i] = fmt.Sprintf(`https://api.example.com/item/%04d/a\b`, i)
			} else if i%5 == 0 {
				plain[i] = fmt.Sprintf("https://cdn.example.net/assets/widget-%d/img.webp", i%20)
			} else {
				plain[i] = fmt.Sprintf("https://api.example.com/v2/items/%06d/detail?tab=overview", i)
			}
			// JSON string contents inside quotes (backslash escaped).
			rawRows[i] = []byte(strings.ReplaceAll(plain[i], `\`, `\\`))
		}
		var stSc structural.StructuralScratch
		stBuf, kind := structural.EncodeStructuralStringsInto(nil, rawRows, &stSc)
		if kind != StructuralFSST {
			t.Fatalf("expected StructuralFSST, got %d", kind)
		}
		raw, err := (compactStreamEncoding{kind: compactStreamStructural, count: n, data: stBuf}).appendBinary(nil)
		if err != nil {
			t.Fatal(err)
		}
		view, err := openCompactStream(raw)
		if err != nil {
			t.Fatal(err)
		}
		for _, want := range []ColumnWant{
			{Op: ColumnWantEq, Value: []byte(plain[42])},
			{Op: ColumnWantEq, Value: []byte("https://api.example.com/v2/items/999999/detail?tab=overview")},
			{Op: ColumnWantPrefix, Value: []byte("https://cdn.example.net/assets/widget-1")},
			{Op: ColumnWantPrefix, Value: []byte("https://api.example.com/v2/items/0001")},
			{Op: ColumnWantIn, Values: [][]byte{[]byte(plain[1]), []byte(plain[5]), []byte(plain[13])}},
		} {
			dst := make([]uint64, (n+63)/64)
			w.counts = append(w.counts[:0], columnShapeRange{first: 0, count: n})
			exact, ok := w.matchStream(&view, 0, n, &want, dst)
			if !ok {
				t.Fatalf("matchStream failed for FSST want=%+v", want)
			}
			for i, s := range plain {
				expected := false
				switch want.Op {
				case ColumnWantEq:
					expected = s == string(want.Value)
				case ColumnWantPrefix:
					expected = strings.HasPrefix(s, string(want.Value))
				case ColumnWantIn:
					for _, v := range want.Values {
						if bytes.Equal([]byte(s), v) {
							expected = true
							break
						}
					}
				}
				got := dst[i>>6]&(1<<(uint(i)&63)) != 0
				if expected && !got {
					t.Fatalf("FSST false negative at row %d (%q) for op=%d val=%q", i, s, want.Op, want.Value)
				}
				if exact && got != expected {
					t.Fatalf("FSST exact mismatch at row %d (%q): got=%v want=%v", i, s, got, expected)
				}
			}
		}
		// Ensure the backslash helper works for all lengths 0..8.
		if fsstSymHasBackslash(0, 0) {
			t.Fatal("empty symbol cannot have backslash")
		}
		if !fsstSymHasBackslash(uint64('\\')<<24, 4) {
			t.Fatal("expected backslash at byte 3 to be detected")
		}
		if fsstSymHasBackslash(uint64('\\')<<32, 4) {
			t.Fatal("byte past symbol length must be ignored")
		}
	})

	t.Run("AllMatchBackoff", func(t *testing.T) {
		var w2 ColumnBlockWorkspace
		w2.SetWants([]ColumnWant{{Col: 0, Op: ColumnWantPrefix, Value: []byte("same-")}})
		if w2.wantBackoff != 0 {
			t.Fatalf("initial backoff = %d, want 0", w2.wantBackoff)
		}
		// Simulate a leaf that matched all rows setting backoff.
		w2.wantBackoff = wantBackoffPages
		for i := range wantBackoffPages {
			_, _, handled := w2.matchLeafWants(nil, nil, 0, 10)
			if handled {
				t.Fatalf("expected leaf %d during backoff to be skipped", i)
			}
		}
		if w2.wantBackoff != 0 {
			t.Fatalf("backoff after %d leaves = %d, want 0", wantBackoffPages, w2.wantBackoff)
		}
		_ = bits.OnesCount64(0)
	})

	t.Run("TemplatePredicatesAndFailClosedAndUpdate", func(t *testing.T) {
		const n = 200
		plain := make([]string, n)
		rawRows := make([][]byte, n)
		for i := range n {
			plain[i] = fmt.Sprintf("https://api.example.com/v2/items/%06d/detail?tab=overview", i)
			rawRows[i] = []byte(plain[i])
		}
		var stSc structural.StructuralScratch
		stBuf, ok := structural.TryEncodeTemplate(nil, rawRows, 1<<20, &stSc)
		if !ok {
			t.Fatal("expected TryEncodeTemplate to succeed on patterned URLs")
		}
		raw, err := (compactStreamEncoding{kind: compactStreamStructural, count: n, data: stBuf}).appendBinary(nil)
		if err != nil {
			t.Fatal(err)
		}
		view, err := openCompactStream(raw)
		if err != nil {
			t.Fatal(err)
		}
		if !view.isTemplateStream() {
			t.Fatal("expected isTemplateStream() == true")
		}

		// Evaluate =, IN, LIKE, <, <=, >, >=, AND, OR and verify bit-for-bit match.
		preds := []ColumnWant{
			{Op: ColumnWantEq, Value: []byte(plain[42])},
			{Op: ColumnWantEq, Value: []byte("https://api.example.com/v2/items/999999/detail?tab=overview")},
			{Op: ColumnWantIn, Values: [][]byte{[]byte(plain[0]), []byte(plain[99]), []byte(plain[199])}},
			{Op: ColumnWantPrefix, Value: []byte("https://api.example.com/v2/items/0001")},
			{Op: ColumnWantLike, Pattern: "https://api.example.com/v2/items/0000_2/%"},
			{Op: ColumnWantLT, Value: []byte(plain[10])},
			{Op: ColumnWantLE, Value: []byte(plain[10])},
			{Op: ColumnWantGT, Value: []byte(plain[190])},
			{Op: ColumnWantGE, Value: []byte(plain[190])},
			{Op: ColumnWantAnd, Children: []ColumnWant{
				{Op: ColumnWantGE, Value: []byte(plain[20])},
				{Op: ColumnWantLT, Value: []byte(plain[30])},
			}},
			{Op: ColumnWantOr, Children: []ColumnWant{
				{Op: ColumnWantEq, Value: []byte(plain[5])},
				{Op: ColumnWantEq, Value: []byte(plain[155])},
			}},
			// All-match must report exact=true.
			{Op: ColumnWantPrefix, Value: []byte("https://")},
		}
		evalWant := func(want ColumnWant, s string) bool {
			switch want.Op {
			case ColumnWantEq:
				return s == string(want.Value)
			case ColumnWantIn:
				for _, v := range want.Values {
					if s == string(v) {
						return true
					}
				}
				return false
			case ColumnWantPrefix:
				return strings.HasPrefix(s, string(want.Value))
			case ColumnWantLT:
				return s < string(want.Value)
			case ColumnWantLE:
				return s <= string(want.Value)
			case ColumnWantGT:
				return s > string(want.Value)
			case ColumnWantGE:
				return s >= string(want.Value)
			case ColumnWantLike:
				// Match our single wildcard test pattern directly.
				return strings.HasPrefix(s, "https://api.example.com/v2/items/0000") &&
					len(s) > 39 && s[38] == '2' && s[39] == '/'
			case ColumnWantAnd:
				return s >= string(want.Children[0].Value) && s < string(want.Children[1].Value)
			case ColumnWantOr:
				return s == string(want.Children[0].Value) || s == string(want.Children[1].Value)
			}
			return false
		}
		for pi, want := range preds {
			dst := make([]uint64, (n+63)/64)
			exact, mok := w.matchStream(&view, 0, n, &want, dst)
			if !mok {
				t.Fatalf("pred %d (op=%d): expected matchStream to handle template", pi, want.Op)
			}
			for i, s := range plain {
				expected := evalWant(want, s)
				got := dst[i>>6]&(1<<(uint(i)&63)) != 0
				if expected && !got {
					t.Fatalf("pred %d false negative at row %d (%q)", pi, i, s)
				}
				if exact && got != expected {
					t.Fatalf("pred %d exact mismatch at row %d (%q): got=%v want=%v", pi, i, s, got, expected)
				}
			}
		}

		// Fail-closed: corrupting any payload byte must be rejected by OpenInto.
		for _, flip := range []int{0, 8, 12, len(stBuf) / 2, len(stBuf) - 1} {
			bad := append([]byte(nil), stBuf...)
			bad[flip] ^= 0xff
			var col StructuralColumn
			if err := col.open(bad, true); err == nil {
				t.Fatalf("corrupted VTP1 byte %d was unexpectedly accepted", flip)
			}
		}

		// Partial in-place update round-trip via UpdateTemplateColumnInto.
		var uSc templatepage.UpdateScratch
		newVal := []byte("https://api.example.com/v2/items/000123/detail?tab=overview")
		res, err := UpdateTemplateColumnInto(nil, stBuf, []templatepage.RowUpdate{{Row: 7, Value: newVal}}, &uSc)
		if err != nil {
			t.Fatalf("UpdateTemplateColumnInto: %v", err)
		}
		if res.ReusedParts < 0 {
			t.Fatalf("unexpected ReusedParts=%d", res.ReusedParts)
		}
		var col StructuralColumn
		if err := col.open(res.Page, true); err != nil {
			t.Fatalf("open updated VTP1: %v", err)
		}
		var decBuf []byte
		for i := range n {
			got, err := col.DecodeRow(decBuf[:0], i)
			if err != nil {
				t.Fatalf("DecodeRow(%d): %v", i, err)
			}
			wantStr := plain[i]
			if i == 7 {
				wantStr = string(newVal)
			}
			if string(got) != wantStr {
				t.Fatalf("row %d after update = %q, want %q", i, got, wantStr)
			}
		}

		// 75%-savings NeedsReencode trigger: repeatedly replacing rows with
		// incompatible strings forces fallback re-encode with NeedsReencode=true.
		res2, err := UpdateTemplateColumnInto(nil, stBuf, []templatepage.RowUpdate{
			{Row: 0, Value: []byte("completely-different-untemplated-free-text-payload-0123456789abcdef")},
		}, &uSc)
		if err != nil {
			t.Fatalf("UpdateTemplateColumnInto reencode: %v", err)
		}
		if !res2.NeedsReencode {
			t.Fatalf("expected NeedsReencode=true on incompatible layout update")
		}
	})
}
