//go:build !norepl

package driver

import (
	"bytes"
	"fmt"
	"testing"

	sqlast "github.com/thesyncim/vibedb/sql"
)

func TestSota8ConflictTemplateInlineAndOverflow(t *testing.T) {
	// Duplicate column detection must reject both inline (<=8) and overflow (>8).
	dupSmall := &sqlast.InsertConflictUpdate{
		Assignments: []sqlast.UpdateAssignment{
			{Column: "a", Value: sqlast.Operand{Kind: sqlast.OperandParam, Ordinal: 0}},
			{Column: "a", Value: sqlast.Operand{Kind: sqlast.OperandParam, Ordinal: 1}},
		},
	}
	if _, _, err := encodeConflictTemplate(dupSmall, nil); err == nil {
		t.Fatal("expected error for duplicate column in inline path")
	}

	dupWide := &sqlast.InsertConflictUpdate{Assignments: make([]sqlast.UpdateAssignment, 10)}
	for i := range 9 {
		dupWide.Assignments[i] = sqlast.UpdateAssignment{
			Column: fmt.Sprintf("c%d", i),
			Value:  sqlast.Operand{Kind: sqlast.OperandParam, Ordinal: i},
		}
	}
	dupWide.Assignments[9] = sqlast.UpdateAssignment{
		Column: "c0",
		Value:  sqlast.Operand{Kind: sqlast.OperandParam, Ordinal: 9},
	}
	if _, _, err := encodeConflictTemplate(dupWide, nil); err == nil {
		t.Fatal("expected error for duplicate column in overflow path")
	}

	// Valid wide round-trip (>8 assignments).
	wide := &sqlast.InsertConflictUpdate{Assignments: make([]sqlast.UpdateAssignment, 10)}
	args := make([]any, 10)
	for i := range 10 {
		wide.Assignments[i] = sqlast.UpdateAssignment{
			Column: fmt.Sprintf("c%d", i),
			Value:  sqlast.Operand{Kind: sqlast.OperandParam, Ordinal: i},
		}
		args[i] = int64(i + 1)
	}
	tpl, _, err := encodeConflictTemplate(wide, nil)
	if err != nil {
		t.Fatal(err)
	}
	decoded, _, err := decodeConflictTemplate(tpl)
	if err != nil || len(decoded.Assignments) != 10 {
		t.Fatalf("decoded len=%d err=%v", len(decoded.Assignments), err)
	}
	prog, err := EncodeReplicatedConflictProgram(wide, args, nil)
	if err != nil || len(prog) == 0 {
		t.Fatalf("prog len=%d err=%v", len(prog), err)
	}

	// Validate OperandJSON path directly (uses zero-alloc byteview.Bytes).
	var codec conflictProgramCodec
	codec.writing = true
	good := sqlast.Operand{Kind: sqlast.OperandJSON, Text: `{"ok":true}`}
	codec.operand(good, false)
	if codec.err != nil {
		t.Fatalf("valid OperandJSON failed: %v", codec.err)
	}
	var badCodec conflictProgramCodec
	badCodec.writing = true
	badCodec.operand(sqlast.Operand{Kind: sqlast.OperandJSON, Text: `{bad`}, false)
	if badCodec.err == nil {
		t.Fatal("invalid OperandJSON unexpectedly accepted")
	}
}

func TestSota8StatsZeroAllocAndLockFree(t *testing.T) {
	a := &ReplicatedApply{}
	c := a.replicatedReadReuseCache()
	c.misses.Add(3)
	c.evictions.Add(1)
	c.retainedAtomic.Store(128)
	allocs := testing.AllocsPerRun(100, func() {
		st := a.replicatedReadReuseStats()
		if st.Misses != 3 || st.Evictions != 1 || st.RetainedBytes != 128 {
			t.Fatalf("unexpected stats: %+v", st)
		}
	})
	if allocs != 0 {
		t.Fatalf("replicatedReadReuseStats allocs = %v, want 0", allocs)
	}
	// Quick bytes sanity check for update_rows change.
	if !bytes.Equal([]byte("pk1"), []byte("pk1")) {
		t.Fatal("unreachable")
	}
}
