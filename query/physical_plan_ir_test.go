package query

import (
	"reflect"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/storeio"
)

func hasPointerField(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Ptr, reflect.UnsafePointer, reflect.Slice, reflect.Map, reflect.Func, reflect.Chan, reflect.Interface, reflect.String:
		return true
	case reflect.Array:
		return hasPointerField(t.Elem())
	case reflect.Struct:
		for i := 0; i < t.NumField(); i++ {
			if hasPointerField(t.Field(i).Type) {
				return true
			}
		}
	}
	return false
}

func TestPhysicalPlanIRPointerFreeAndDeterminism(t *testing.T) {
	if hasPointerField(reflect.TypeOf(PhysicalPlan{})) {
		t.Fatal("PhysicalPlan must be strictly pointer-free (noscan)")
	}
	if hasPointerField(reflect.TypeOf(storeio.VCS1HLL{})) {
		t.Fatal("VCS1HLL must be strictly pointer-free (noscan)")
	}

	stats := buildTestCBOStats(t)
	params := DefaultCBOCostParams()
	preds := []CBOPredicate{{ColID: 3, Op: CBOPredEq, Kind: storeio.VCS1KindInt64, Key: storeio.VCS1OrderKeyInt64(42)}}
	caps := CBOStorageCaps{HasBSI1: true, HasCWPT: true, HasCSBA: true, RowBytes: 256, HasOrderBy: true, HasLimit: true, Limit: 10}

	p1, ok := BuildSingleTablePlan(7, &stats, preds, caps, params)
	if !ok {
		t.Fatal("BuildSingleTablePlan failed")
	}
	if err := p1.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	p2, ok := BuildSingleTablePlan(7, &stats, preds, caps, params)
	if !ok || p1.Fingerprint() != p2.Fingerprint() {
		t.Fatalf("non-deterministic fingerprint: %#x vs %#x", p1.Fingerprint(), p2.Fingerprint())
	}

	var buf [256]byte
	exp := string(p1.AppendExplainInto(buf[:0]))
	if !strings.Contains(exp, "Sort(TopN=10") || !strings.Contains(exp, "Scan(BSI1,t=7,pushFilter") {
		t.Fatalf("unexpected explain: %s", exp)
	}

	jp, ok := BuildTwoWayJoinPlan(1, 2, &stats, &stats, preds, nil, caps, CBOStorageCaps{HasCSBA: true, RowBytes: 64}, 4, true, params)
	if !ok {
		t.Fatal("BuildTwoWayJoinPlan failed")
	}
	if err := jp.Validate(); err != nil {
		t.Fatalf("Validate(join): %v", err)
	}
	if jp.Fingerprint() == p1.Fingerprint() {
		t.Fatal("join and single-table plans collided on fingerprint")
	}
	jexp := string(jp.AppendExplainInto(buf[:0]))
	if !strings.Contains(jexp, "Join(") || !strings.Contains(jexp, "build=") {
		t.Fatalf("unexpected join explain: %s", jexp)
	}

	// Corrupt plan fails validation.
	bad := jp
	bad.Nodes[0].Left = 0 // self-cycle
	if err := bad.Validate(); err == nil {
		t.Fatal("expected cycle rejection")
	}
	bad = jp
	bad.Root = 99
	if err := bad.Validate(); err == nil {
		t.Fatal("expected root out-of-bounds rejection")
	}
}

func TestPhysicalPlanIRWarmZeroAllocs(t *testing.T) {
	stats := buildTestCBOStats(t)
	params := DefaultCBOCostParams()
	preds := []CBOPredicate{{ColID: 3, Op: CBOPredEq, Kind: storeio.VCS1KindInt64, Key: storeio.VCS1OrderKeyInt64(42)}}
	caps := CBOStorageCaps{HasBSI1: true, HasCWPT: true, HasCSBA: true, RowBytes: 256, HasOrderBy: true, HasLimit: true, Limit: 10}
	var buf [512]byte
	var plan PhysicalPlan

	check := func(name string, fn func()) {
		t.Helper()
		fn()
		if allocs := alloctest.PerRun(100, fn); allocs != 0 {
			t.Fatalf("%s allocs/run = %.2f, want 0", name, allocs)
		}
	}
	check("BuildSingleTablePlan", func() {
		plan, _ = BuildSingleTablePlan(7, &stats, preds, caps, params)
	})
	check("BuildTwoWayJoinPlan", func() {
		plan, _ = BuildTwoWayJoinPlan(1, 2, &stats, &stats, preds, nil, caps, caps, 4, true, params)
	})
	check("Validate", func() {
		if err := plan.Validate(); err != nil {
			t.Fatal(err)
		}
	})
	check("Fingerprint", func() {
		_ = plan.Fingerprint()
	})
	check("AppendExplainInto", func() {
		_ = plan.AppendExplainInto(buf[:0])
	})
}
