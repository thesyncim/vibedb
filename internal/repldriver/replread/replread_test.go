package replread

import (
	"bytes"
	"errors"
	"math"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibekit/orderedkey"
)

func TestGlobalIndexMarkerAndLocator(t *testing.T) {
	marker := AppendGlobalIndexMarker(nil, 42, 7)
	if string(marker) != "[42,7]" {
		t.Fatalf("marker = %q, want [42,7]", marker)
	}
	if err := ValidateGlobalIndexLocator([]byte(`["abc",123]`), 2); err != nil {
		t.Fatalf("valid locator rejected: %v", err)
	}
	if err := ValidateGlobalIndexLocator([]byte(`[true]`), 1); !errors.Is(err, ErrGlobalIndexRelation) {
		t.Fatalf("bool locator err = %v, want ErrGlobalIndexRelation", err)
	}
	if !GlobalIndexLocatorsEqual([]byte(`["abc",12.0]`), []byte(`["abc",12]`), 2) {
		t.Fatal("equivalent locators reported unequal")
	}
	if GlobalIndexLocatorsEqual([]byte(`["abc",12]`), []byte(`["abc",13]`), 2) {
		t.Fatal("distinct locators reported equal")
	}
	keys := [][]byte{{1}, {2}}
	noop := func([]byte) error { return nil }
	if err := ValidateGlobalIndexLookupArgs("idx", 1, 1, keys, 2, -1, -1, noop); err != nil {
		t.Fatalf("valid lookup args rejected: %v", err)
	}
	if err := ValidateGlobalIndexLookupArgs("idx", 1, 1, [][]byte{{2}, {1}}, 2, -1, -1, noop); !errors.Is(err, ErrGlobalIndexRelation) {
		t.Fatalf("unsorted keys err = %v, want ErrGlobalIndexRelation", err)
	}
}

func TestDistributedTargetStateRoundTrip(t *testing.T) {
	var id distributedtxn.ID
	id[0] = 9
	commit, err := NewDistributedTargetCommit(id, 4, 17)
	if err != nil {
		t.Fatalf("NewDistributedTargetCommit: %v", err)
	}
	rev, rows, err := OpenDistributedTargetState(commit.Document)
	if err != nil {
		t.Fatalf("OpenDistributedTargetState: %v", err)
	}
	if rev != 5 || rows != 17 {
		t.Fatalf("decoded = (%d,%d), want (5,17)", rev, rows)
	}
	bad := append([]byte(nil), commit.Document...)
	bad[0] ^= 0xff
	if _, _, err := OpenDistributedTargetState(bad); !errors.Is(err, ErrDistributedTransactionConflict) {
		t.Fatalf("corrupt magic err = %v, want ErrDistributedTransactionConflict", err)
	}
	if _, err := NewDistributedTargetCommit(id, math.MaxUint64, 0); !errors.Is(err, ErrDistributedTransactionConflict) {
		t.Fatalf("overflow revision err = %v", err)
	}
}

func TestPromotionParityChecks(t *testing.T) {
	src := TableDeclView{
		Checks:      []string{" a > 0 ", "b < 10"},
		Fields:      []SchemaFieldView{{Path: "/id", SQLType: "TIMESTAMPTZ", DefaultSQL: "now()"}},
		PrimaryKeys: []string{"/id"},
	}
	dst := TableDeclView{
		Checks:      []string{"b < 10", "a > 0"},
		Fields:      []SchemaFieldView{{Path: "/id", SQLType: "TIMESTAMP WITH TIME ZONE", DefaultSQL: "now()"}},
		PrimaryKeys: []string{"/id"},
	}
	if err := VerifyDeclarationViews(src, dst, "trig_", map[string]TableDeclView{}); err != nil {
		t.Fatalf("equivalent declarations failed: %v", err)
	}
	dst.Checks = []string{"a > 0"}
	if err := VerifyDeclarationViews(src, dst, "trig_", map[string]TableDeclView{}); err == nil {
		t.Fatal("expected CHECK mismatch error")
	}
	if got := ColumnToPointer("a/b~c"); got != "/a~1b~0c" {
		t.Fatalf("ColumnToPointer = %q, want /a~1b~0c", got)
	}
}

func TestAdjacencyIntegerDecoding(t *testing.T) {
	frame, ok := orderedkey.AppendNumber(nil, []byte("42"), orderedkey.Ascending)
	if !ok {
		t.Fatal("AppendNumber failed")
	}
	fail := errors.New("fail")
	u, err := AdjacencyUint(frame, 32, fail)
	if err != nil || u != 42 {
		t.Fatalf("AdjacencyUint = (%d,%v), want (42,nil)", u, err)
	}
	s, err := AdjacencyInt(frame, fail)
	if err != nil || s != 42 {
		t.Fatalf("AdjacencyInt = (%d,%v), want (42,nil)", s, err)
	}
	neg, ok := orderedkey.AppendNumber(nil, []byte("-7"), orderedkey.Ascending)
	if !ok {
		t.Fatal("AppendNumber negative failed")
	}
	if _, err := AdjacencyUint(neg, 32, fail); !errors.Is(err, fail) {
		t.Fatalf("negative uint err = %v, want fail", err)
	}
	if sv, err := AdjacencyInt(neg, fail); err != nil || sv != -7 {
		t.Fatalf("negative int = (%d,%v), want (-7,nil)", sv, err)
	}
}

func TestReuseExecutorHelpers(t *testing.T) {
	var gen atomic.Uint64
	if got := NextGeneration(&gen); got != 1 {
		t.Fatalf("first gen = %d, want 1", got)
	}
	var states [ReadReuseSlotCount]ReuseSlotState
	states[2].V.Store(ReadReuseSlotParked)
	if got := CountParkedSlots(&states); got != 1 {
		t.Fatalf("parked = %d, want 1", got)
	}
	if idx := TryClaimIdle(&states); idx != 0 {
		t.Fatalf("TryClaimIdle = %d, want 0", idx)
	}
	var retained int64
	var retainedAtomic atomic.Int64
	var slotRetained int64
	if !UpdateRetainedLocked(&retained, &retainedAtomic, &slotRetained, 128, 256) {
		t.Fatal("expected retained update to fit")
	}
	if UpdateRetainedLocked(&retained, &retainedAtomic, &slotRetained, 300, 256) {
		t.Fatal("expected retained update over budget to fail")
	}
	ReleaseRetainedLocked(&retained, &retainedAtomic, slotRetained)
	if retained != 0 || retainedAtomic.Load() != 0 {
		t.Fatalf("retained after release = (%d,%d), want (0,0)", retained, retainedAtomic.Load())
	}
	var claimed [ReadReuseSlotCount]int
	if n := ClaimParkedForShutdown(&states, &claimed); n != 1 || claimed[0] != 2 {
		t.Fatalf("ClaimParkedForShutdown = (%d,%v), want (1,[2])", n, claimed[:n])
	}
}

func TestPointExecutionAndReplayClock(t *testing.T) {
	var p PointExecution
	p.Bind([]byte("k1"), []byte(`{"id":"k1"}`), true, "docs", []string{"/id"}, 64, "tok")
	found, err := p.ValidateCandidates(
		[][]byte{[]byte("/id")},
		[][]byte{[]byte("k1")},
		func(paths [][]byte, want []string) bool {
			return len(paths) == 1 && len(want) == 1 && bytes.Equal(paths[0], []byte(want[0]))
		},
	)
	if err != nil || !found {
		t.Fatalf("ValidateCandidates hit = (%v,%v), want (true,nil)", found, err)
	}
	found, err = p.ValidateCandidates(
		[][]byte{[]byte("/id")},
		[][]byte{[]byte("k2")},
		func(paths [][]byte, want []string) bool { return true },
	)
	if err != nil || found {
		t.Fatalf("ValidateCandidates miss = (%v,%v), want (false,nil)", found, err)
	}
	p.Reset(64)
	if len(p.Key) != 0 || len(p.Raw) != 0 {
		t.Fatalf("Reset did not clear Key/Raw")
	}
	if c := ReplayClock((*hlc.StatementTimes)(nil)); c.Transaction != 0 {
		t.Fatalf("ReplayClock(nil) = %+v, want zero", c)
	}
}
