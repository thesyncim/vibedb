package query

import (
	"bytes"
	"fmt"
	"sync"
	"testing"

	"github.com/thesyncim/vibejson"

	"github.com/thesyncim/vibedb-ext/alloctest"
	"github.com/thesyncim/vibejson/x/byteview"
)

func parseFastJSONInt64(raw []byte) (int64, bool) {
	n := len(raw)
	if n == 0 || (raw[0] == '0' && n > 1) || (raw[0] == '-' && (n == 1 || raw[1] == '0' || n > 19)) || (raw[0] != '-' && n > 18) {
		return 0, false
	}
	return int64Spelling(byteview.String(raw))
}

func TestFindFlatObjectKeyLastWinsParity(t *testing.T) {
	cases := []struct {
		name string
		raw  string
		key  string
	}{
		{"empty_obj", `{}`, "id"},
		{"simple_int", `{"id":42,"name":"alice"}`, "id"},
		{"second_int", `{"id":42,"t_id":7,"m_id":99}`, "t_id"},
		{"last_int", `{"id":42,"t_id":7,"m_id":99}`, "m_id"},
		{"missing", `{"id":42,"t_id":7}`, "m_id"},
		{"dup_last_wins_int", `{"id":1,"x":2,"id":99}`, "id"},
		{"dup_last_wins_null", `{"id":1,"id":null}`, "id"},
		{"dup_last_wins_str", `{"a":"first","a":"second"}`, "a"},
		{"whitespace", " { \"id\" : 123 , \"s\" : \"hello\" } ", "s"},
		{"escaped_val_skip", `{"a":"x\"y\\z","id":55}`, "id"},
		{"escaped_val_match", `{"a":"x\u00671","id":55}`, "a"},
		{"escaped_key_fallback", `{"i\u0064":12,"x":3}`, "id"},
		{"nested_obj_fallback", `{"nested":{"a":1},"id":12}`, "id"},
		{"nested_arr_fallback", `{"arr":[1,2],"id":12}`, "id"},
		{"bool_null_float", `{"b":true,"f":false,"n":null,"x":1.0,"e":1e5,"neg":-42,"nz":-0}`, "neg"},
		{"float_key", `{"x":1.0,"y":2}`, "x"},
		{"exp_key", `{"e":1e5,"y":2}`, "e"},
		{"neg_zero", `{"nz":-0,"y":2}`, "nz"},
		{"big_int", `{"big":1234567890123456789}`, "big"},
		{"malformed_trunc", `{"id":12,"s":"abc\`, "id"},
		{"non_object", `[1,2,3]`, "id"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			raw := []byte(tc.raw)
			ptr, err := vibejson.CompilePointer("/" + tc.key)
			if err != nil {
				t.Fatalf("CompilePointer: %v", err)
			}
			got, found, ok := findFlatObjectKeyLastWins(raw, tc.key)
			if !ok {
				return // intentional fallback to CompiledPointer.GetRawTrusted
			}
			want, wantFound, wantErr := ptr.GetRawTrusted(raw)
			if wantErr != nil {
				t.Fatalf("flat scanner accepted input that GetRawTrusted rejected: %v", wantErr)
			}
			if found != wantFound {
				t.Fatalf("found=%v want=%v (raw=%s key=%s)", found, wantFound, tc.raw, tc.key)
			}
			if found && !bytes.Equal(got, want.Src) {
				t.Fatalf("got=%q want=%q (raw=%s key=%s)", got, want.Src, tc.raw, tc.key)
			}
		})
	}

	// Verify parseFastJSONInt64 exact bounds.
	intCases := []struct {
		raw  string
		want int64
		ok   bool
	}{
		{"0", 0, true},
		{"42", 42, true},
		{"-42", -42, true},
		{"999999999999999999", 999999999999999999, true},
		{"-999999999999999999", -999999999999999999, true},
		{"1234567890123456789", 0, false},
		{"-0", 0, false},
		{"01", 0, false},
		{"1.0", 0, false},
		{"1e5", 0, false},
		{"null", 0, false},
		{`"42"`, 0, false},
		{"", 0, false},
	}
	for _, tc := range intCases {
		got, ok := parseFastJSONInt64([]byte(tc.raw))
		if ok != tc.ok || got != tc.want {
			t.Fatalf("parseFastJSONInt64(%q) = (%d,%v), want (%d,%v)", tc.raw, got, ok, tc.want, tc.ok)
		}
	}
}

func TestRelationJoinFlatScannerZeroAllocs(t *testing.T) {
	raw := []byte(`{"id":123,"t_id":7,"m_id":45,"a":9,"b":"g1","val":123}`)
	if allocs := alloctest.PerRun(200, func() {
		v, found, ok := findFlatObjectKeyLastWins(raw, "m_id")
		if !ok || !found {
			panic("expected hit")
		}
		iv, iok := parseFastJSONInt64(v)
		if !iok || iv != 45 {
			panic("expected 45")
		}
	}); allocs != 0 {
		t.Fatalf("flat scan + int64 parse allocated %.2f allocs/run, want 0", allocs)
	}
}

func TestRelationJoinPinnedDimCacheParityAndInvalidation(t *testing.T) {
	db, resolve := buildJoinOptimizeTestDB(t, 400, 50, 20)
	sqlText := `SELECT h.id, m.tag, t.label FROM huge h JOIN mid m ON h.m_id = m.id JOIN tiny t ON m.t_id = t.id ORDER BY h.id`

	snap1 := db.Snapshot()
	buildsBefore := relationJoinDimCache.BuildCount()

	stmt, err := PrepareStatement(sqlText)
	if err != nil {
		t.Fatal(err)
	}
	if err := stmt.OptimizeJoins(resolve); err != nil {
		t.Fatal(err)
	}
	want1, _ := runSQLRows(t, snap1, stmt)
	if len(want1) < 390 {
		t.Fatalf("unexpectedly few join rows on 400x50x20: got %d, want >= 390", len(want1))
	}
	buildsAfterCold := relationJoinDimCache.BuildCount()
	if buildsAfterCold <= buildsBefore {
		t.Fatalf("expected cold join to populate relationJoinDimCache: before=%d after=%d", buildsBefore, buildsAfterCold)
	}

	// Warm repeat on reused statement must not rebuild.
	got1, _ := runSQLRows(t, snap1, stmt)
	if relationJoinDimCache.BuildCount() != buildsAfterCold {
		t.Fatalf("reused warm join rebuilt dim cache: cold=%d warm=%d", buildsAfterCold, relationJoinDimCache.BuildCount())
	}
	if len(got1) != len(want1) {
		t.Fatalf("row count mismatch: got=%d want=%d", len(got1), len(want1))
	}
	for i := range want1 {
		if got1[i] != want1[i] {
			t.Fatalf("row %d mismatch: got=%s want=%s", i, got1[i], want1[i])
		}
	}

	// Warm repeat on a fresh statement must also hit cache.
	fresh, err := PrepareStatement(sqlText)
	if err != nil {
		t.Fatal(err)
	}
	if err := fresh.OptimizeJoins(resolve); err != nil {
		t.Fatal(err)
	}
	gotFresh, _ := runSQLRows(t, snap1, fresh)
	fresh.Release()
	if relationJoinDimCache.BuildCount() != buildsAfterCold {
		t.Fatalf("fresh-stmt warm join rebuilt dim cache: cold=%d warm=%d", buildsAfterCold, relationJoinDimCache.BuildCount())
	}
	if len(gotFresh) != len(want1) {
		t.Fatalf("fresh row count mismatch: got=%d want=%d", len(gotFresh), len(want1))
	}

	// Mutate tiny dimension table -> generation advances -> cache must miss and reflect new row.
	tinyTbl, ok := db.Table("tiny")
	if !ok {
		t.Fatal("missing tiny table")
	}
	if _, err := tinyTbl.Put([]byte("999"), []byte(`{"id":999,"a":999,"b":"g0","label":"new-region"}`)); err != nil {
		t.Fatal(err)
	}
	midTbl, ok := db.Table("mid")
	if !ok {
		t.Fatal("missing mid table")
	}
	if _, err := midTbl.Put([]byte("1"), []byte(`{"id":1,"t_id":999,"tag":"updated-mid"}`)); err != nil {
		t.Fatal(err)
	}
	snap2 := db.Snapshot()
	got2, _ := runSQLRows(t, snap2, stmt)
	if relationJoinDimCache.BuildCount() <= buildsAfterCold {
		t.Fatalf("mutated snapshot reused stale dim cache: before=%d after=%d", buildsAfterCold, relationJoinDimCache.BuildCount())
	}
	foundUpdated := false
	for _, r := range got2 {
		if bytes.Contains([]byte(r), []byte("updated-mid")) && bytes.Contains([]byte(r), []byte("new-region")) {
			foundUpdated = true
			break
		}
	}
	if !foundUpdated {
		t.Fatalf("mutated dimension row missing from join result (len=%d)", len(got2))
	}

	// Old snapshot snap1 must still serve its original rows cleanly.
	gotOld, _ := runSQLRows(t, snap1, stmt)
	if len(gotOld) != len(want1) || gotOld[0] != want1[0] {
		t.Fatalf("old snapshot result corrupted after mutation")
	}

	// Different join column on the same table must never collide.
	altSQL := `SELECT h.id, m.tag FROM huge h JOIN mid m ON h.m_id = m.t_id ORDER BY h.id`
	altStmt, err := PrepareStatement(altSQL)
	if err != nil {
		t.Fatal(err)
	}
	altRows, _ := runSQLRows(t, snap2, altStmt)
	altStmt.Release()
	if len(altRows) == 0 {
		t.Fatal("expected rows for alternate join column m.t_id")
	}

	// Concurrent fresh-stmt race stress.
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 12 {
				s, err := PrepareStatement(sqlText)
				if err != nil {
					errs <- err
					return
				}
				if err := s.OptimizeJoins(resolve); err != nil {
					s.Release()
					errs <- err
					return
				}
				var e Exec
				cur, err := s.RunInto(&e, FromDatabase(snap2, s.Table()), nil)
				if err != nil {
					e.Release()
					s.Release()
					errs <- err
					return
				}
				n := 0
				for cur.Next() {
					n++
				}
				e.Release()
				s.Release()
				if n != len(got2) {
					errs <- fmt.Errorf("concurrent row count=%d want=%d", n, len(got2))
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	stmt.Release()
}

func BenchmarkRelationJoinFlatKeyVsTrustedSeeker(b *testing.B) {
	raw := []byte(`{"id":1234,"t_id":27,"m_id":489,"a":19,"b":"g1","val":1234}`)
	ptr, err := vibejson.CompilePointer("/m_id")
	if err != nil {
		b.Fatal(err)
	}
	b.Run("trusted-seeker", func(b *testing.B) {
		var text []byte
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			resolved, ok, err := ptr.GetRawTrusted(raw)
			if err != nil || !ok {
				b.Fatal(err)
			}
			text = text[:0]
			sc := classifyRawInto(resolved, &text)
			if !sc.isInt {
				b.Fatal("expected int")
			}
			sqlSink += int(sc.ival)
		}
	})
	b.Run("flat-object-fast", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			resolved, found, ok := findFlatObjectKeyLastWins(raw, "m_id")
			if !ok || !found {
				b.Fatal("expected hit")
			}
			iv, iok := parseFastJSONInt64(resolved)
			if !iok {
				b.Fatal("expected int")
			}
			sqlSink += int(iv)
		}
	})
}
