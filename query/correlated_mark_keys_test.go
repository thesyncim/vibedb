package query

import (
	"hash/maphash"
	"testing"
)

func TestCorrelatedMarkDomainMaskSemanticR2(t *testing.T) {
	// Under semanticJSONB, cross-domain and container values are comparable.
	mask := uint8(1<<kindNumber) | uint8(1<<kindContainer)
	if err := validateMarkDomainMask(semanticJSONB, mask, 0, scalar{kind: kindString, sval: "a"}, Eq, true); err != nil {
		t.Fatalf("validateMarkDomainMask(semanticJSONB) unexpected error: %v", err)
	}
	// Under semanticDefault, cross-domain comparison still fails.
	if err := validateMarkDomainMask(semanticDefault, mask, 0, scalar{kind: kindString, sval: "a"}, Eq, true); err == nil {
		t.Fatal("validateMarkDomainMask(semanticDefault) expected domain error, got nil")
	}

	// Verify markBinding.matches threads valueSem into validateMarkDomainMask for
	// both IN and scalar subquery probes.
	var b markBinding
	b.seed = maphash.MakeSeed()
	b.plan = planMark{
		kind:     correlatedMarkIn,
		valueSem: semanticJSONB,
		probe:    0,
		op:       Eq,
	}
	b.text = []byte("1")
	b.groups = []markGroup{{
		hash:       0x9e3779b97f4a7c15,
		next:       markEmpty,
		valueKinds: uint8(1 << kindNumber),
		hasNull:    false,
		rows:       1,
		first:      markCell{flags: uint8(kindNumber) | markCellIsIntBit, off: 0, size: 1, ival: 1},
	}}
	b.groupBuckets = []int32{0}
	b.groupMask = 0
	var sc evalScratch
	cols := [][]scalar{{scalar{kind: kindString, sval: `"1"`, raw: []byte(`"1"`)}}}
	if b.matches(cols, 0, &sc) {
		t.Fatal("expected JSON string \"1\" != number 1")
	}
	if sc.err != nil {
		t.Fatalf("unexpected error for semanticJSONB IN probe: %v", sc.err)
	}

	// Scalar subquery path.
	b.plan.kind = correlatedMarkScalar
	b.plan.authoredOp = Eq
	sc = evalScratch{}
	if b.matches(cols, 0, &sc) {
		t.Fatal("expected JSON string \"1\" != number 1 in scalar probe")
	}
	if sc.err != nil {
		t.Fatalf("unexpected error for semanticJSONB scalar probe: %v", sc.err)
	}
}
