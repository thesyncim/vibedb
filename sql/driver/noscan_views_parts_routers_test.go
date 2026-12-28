package driver

import (
	"context"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/bytemap"
)

func TestNoscanWASMFuncSnapshotUnified(t *testing.T) {
	empty := buildWASMFuncSnapshot(nil, nil)
	if empty != emptyWASMFuncSnapshot {
		t.Fatal("expected emptyWASMFuncSnapshot singleton")
	}

	sqlFn := compiledSQLFunc{name: "shared_fn"}
	sqlOnly := compiledSQLFunc{name: "only_sql"}
	longName := strings.Repeat("a", 70)
	longSQL := compiledSQLFunc{name: longName}
	wasmFn := compiledWASMFunc{meta: persistedWASMFunc{Name: "shared_fn"}}
	wasmOnly := compiledWASMFunc{meta: persistedWASMFunc{Name: "only_wasm"}}

	reg := newWASMFuncRegistry()
	reg.snap.Store(buildWASMFuncSnapshot(
		[]compiledWASMFunc{wasmFn, wasmOnly},
		[]compiledSQLFunc{sqlFn, sqlOnly, longSQL},
	))

	if got := reg.Count(); got != 5 {
		t.Fatalf("Count()=%d, want 5", got)
	}
	if got, ok := reg.LookupCustomFunc("SHARED_FN"); !ok {
		t.Fatalf("WASM must win on collision: got (%v, %v)", got, ok)
	} else if wf, isWASM := got.(*compiledWASMFunc); !isWASM || wf.meta.Name != wasmFn.meta.Name {
		t.Fatalf("WASM must win on collision: got %T (%v)", got, got)
	}
	if got, ok := reg.LookupCustomFunc("Only_SQL"); !ok {
		t.Fatalf("SQL lookup mismatch: got (%v, %v)", got, ok)
	} else if sf, isSQL := got.(*compiledSQLFunc); !isSQL || sf.name != sqlOnly.name {
		t.Fatalf("SQL lookup mismatch: got %T (%v)", got, got)
	}
	if got, ok := reg.LookupCustomFunc(strings.ToUpper(longName)); !ok {
		t.Fatalf("long >64B mixed-case lookup mismatch: got (%v, %v)", got, ok)
	} else if sf, isSQL := got.(*compiledSQLFunc); !isSQL || sf.name != longSQL.name {
		t.Fatalf("long >64B mixed-case lookup mismatch: got %T (%v)", got, got)
	}
	if reg.HasFunc("missing") {
		t.Fatal("unexpected hit for missing function")
	}

	if a := testing.AllocsPerRun(100, func() {
		if !reg.HasFunc("only_wasm") || !reg.HasFunc("ONLY_SQL") {
			t.Fatal("unexpected miss")
		}
		if _, ok := reg.LookupCustomFunc("only_sql"); !ok {
			t.Fatal("unexpected miss")
		}
	}); a != 0 {
		t.Fatalf("warm wasmFuncSnapshot lookups allocated %.2f times, want 0", a)
	}
}

func TestNoscanRowLockTableFreelistAndReleaseExcept(t *testing.T) {
	var rl rowLockTable
	ctx := context.Background()
	t1, t2 := &tx{}, &tx{}

	if acq, _, tr, err := rl.acquire(ctx, t1, "orders", "k1", rowLockShare, false, false); err != nil || !acq || !tr {
		t.Fatalf("acquire k1: acq=%v tr=%v err=%v", acq, tr, err)
	}
	if acq, _, _, err := rl.acquire(ctx, t1, "orders", "k2", rowLockUpdate, false, false); err != nil || !acq {
		t.Fatalf("acquire k2: acq=%v err=%v", acq, err)
	}
	if acq, _, _, err := rl.acquire(ctx, t2, "orders", "k1", rowLockShare, true, false); err != nil || !acq {
		t.Fatalf("shared acquire k1 by t2: acq=%v err=%v", acq, err)
	}
	// k2 is exclusively held by t1.
	if acq, _, _, err := rl.acquire(ctx, t2, "orders", "k2", rowLockShare, true, false); err == nil || acq {
		t.Fatalf("expected conflict on k2, got acq=%v err=%v", acq, err)
	}

	var keep bytemap.Set
	keep.AddString("k2")
	rl.releaseExcept(t1, 0, "orders", &keep)
	if len(t1.rowLocks) != 1 || t1.rowLocks[0].pk != "k2" {
		t.Fatalf("releaseExcept kept wrong locks: %+v", t1.rowLocks)
	}
	rl.releaseOwner(t1)
	rl.releaseOwner(t2)
	rl.mu.Lock()
	leaked := rl.lenLocked()
	rl.mu.Unlock()
	if leaked != 0 {
		t.Fatalf("leaked %d locks", leaked)
	}

	// Warm acquire+release reuses freelist slots and holders backing slice (0 allocs/op).
	if a := testing.AllocsPerRun(100, func() {
		if acq, _, _, err := rl.acquire(ctx, t1, "orders", "k1", rowLockUpdate, false, false); err != nil || !acq {
			t.Fatalf("warm acquire failed: %v", err)
		}
		rl.releaseOwner(t1)
	}); a != 0 {
		t.Fatalf("warm rowLockTable acquire+release allocated %.2f times, want 0", a)
	}
}

func TestNoscanSemiJoinFTSCacheAndFlatAttrs(t *testing.T) {
	pTok := complexTableToken{name: "p", schemaRev: 1, rowCount: 10}
	mTok := complexTableToken{name: "m", schemaRev: 1, rowCount: 20}
	r1 := &semiJoinFTSResult{driver: "d1", numRows: 1}
	r2 := &semiJoinFTSResult{driver: "d2", numRows: 2}

	c := buildSemiJoinFTSCache(pTok, mTok, nil, "q1", r1)
	c = buildSemiJoinFTSCache(pTok, mTok, c, "q2", r2)
	if got, ok := c.lookup("q1"); !ok || got.driver != r1.driver || got.numRows != r1.numRows {
		t.Fatalf("q1 lookup mismatch: (%v, %v)", got, ok)
	}
	if got, ok := c.lookup("q2"); !ok || got.driver != r2.driver || got.numRows != r2.numRows {
		t.Fatalf("q2 lookup mismatch: (%v, %v)", got, ok)
	}
	if _, ok := c.lookup("missing"); ok {
		t.Fatal("unexpected hit")
	}
	if a := testing.AllocsPerRun(100, func() {
		if got, ok := c.lookup("q2"); !ok || got.driver != r2.driver || got.numRows != r2.numRows {
			t.Fatal("lookup mismatch")
		}
	}); a != 0 {
		t.Fatalf("warm semiJoinFTSCache.lookup allocated %.2f times, want 0", a)
	}

	// Verify flat pointer-free attrArena matching and parseFlatJSONObject.
	kvs, ok := parseFlatJSONObject(`{"tier":"pro","active":true,"score":42}`)
	if !ok || len(kvs) != 3 {
		t.Fatalf("parseFlatJSONObject: ok=%v kvs=%+v", ok, kvs)
	}
	var idx complexSnapIndex
	idx.attrOffs = []uint32{0, 0}
	for _, kv := range kvs {
		kOff := uint32(len(idx.attrArena))
		idx.attrArena = append(idx.attrArena, kv.key...)
		vOff := uint32(len(idx.attrArena))
		idx.attrArena = append(idx.attrArena, kv.val...)
		idx.attrKV = append(idx.attrKV, complexKVSpan{
			kOff: kOff, kLen: uint32(len(kv.key)),
			vOff: vOff, vLen: uint32(len(kv.val)),
		})
	}
	idx.attrOffs[1] = uint32(len(idx.attrKV))
	if !idx.rowAttrsMatch(0, []complexKV{{key: "tier", val: "pro"}, {key: "active", val: "true"}}, []string{"banned"}) {
		t.Fatal("expected flat attr match")
	}
	if idx.rowAttrsMatch(0, nil, []string{"tier"}) {
		t.Fatal("expected notKeys mismatch")
	}
}

func TestNoscanPrunePartitionsDedup(t *testing.T) {
	pm := &tablePartitionMeta{
		Children: []childPartitionMeta{
			{Name: "p1", IsNumeric: true, HasLower: true, LowerNum: 0, HasUpper: true, UpperNum: 10},
			{Name: "p2", IsNumeric: true, HasLower: true, LowerNum: 10, HasUpper: true, UpperNum: 20},
		},
		DefaultChild: "p_def",
	}
	matched, pruned, total := pm.prune(partitionRange{
		hasPoints: true,
		isNum:     true,
		points: []partitionPoint{
			{num: 1, isNum: true},
			{num: 5, isNum: true},
			{num: 99, isNum: true},
			{num: 100, isNum: true},
		},
	})
	if total != 3 || pruned != 1 || len(matched) != 2 || matched[0] != "p1" || matched[1] != "p_def" {
		t.Fatalf("prunePartitions: matched=%v pruned=%d total=%d", matched, pruned, total)
	}
}

func TestNoscanSchemaMetaFieldPositions(t *testing.T) {
	dst := &schemaMeta{Fields: []schemaFieldMeta{
		{Path: "/a", Required: true},
		{Path: "/b"},
		{Path: "/c"},
		{Path: "/d"},
	}}
	src := &schemaMeta{Fields: []schemaFieldMeta{
		{Path: "/c", DefaultSQL: "'x'"},
		{Path: "/a"},
		{Path: "/b"},
	}}
	dst.preserveFieldMetadata(src)
	if dst.Fields[0].Path != "/c" || dst.Fields[0].DefaultSQL != "'x'" || dst.Fields[1].Path != "/a" || dst.Fields[2].Path != "/b" || dst.Fields[3].Path != "/d" {
		t.Fatalf("unexpected field order: %+v", dst.Fields)
	}
}
