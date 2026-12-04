package replicatedstate

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/replication"
)

func TestAsOfReadCutForEachUndoAboveAndOwnership(t *testing.T) {
	d := newAsOfDriver(t, 4)

	machine := d.fixture.machine
	if _, err := machine.ArmAsOf(); err != nil {
		t.Fatal(err)
	}
	deleteKey := func(key string) {
		t.Helper()
		command := commandValue(d.fixture.binding, d.ordinal+1)
		command.Fingerprint = sha256.Sum256([]byte(fmt.Sprintf("asof-del-%d", d.ordinal)))
		command.AckThrough = command.ClientSequence - 1
		command.Batches = []replication.RelationMutationBatch{{
			Relation: 1,
			Mutations: []replication.Mutation{{
				Kind: replication.MutationDelete,
				Key:  []byte(key),
			}},
		}}
		d.ordinal++
		encoded := encodeCommand(t, command)
		if _, err := machine.ApplyNormal(d.meta(), encoded); err != nil {
			t.Fatalf("delete %s: %v", key, err)
		}
		if code := bundleCompletionResult(t, machine, encoded); code != ResultApplied {
			t.Fatalf("delete %s completion = %d", key, code)
		}
	}

	// Initial state at T1:
	// asof-0 = v1 (untouched after T1),
	// asof-1 = v1 (deleted after T1),
	// asof-2 = v1 (updated twice after T1).
	// asof-3 does not exist at T1 (inserted after T1).
	d.put("asof-0")
	d.put("asof-1")
	d.put("asof-2")
	t1 := machine.CommitClock()

	// Apply mutations strictly above T1, then advance wall clock past closure lag.
	deleteKey("asof-1")
	d.put("asof-2")
	d.put("asof-2")
	d.put("asof-3")
	d.tick(5_000_000_000)

	var cut AsOfReadCut
	if err := machine.DataReadCutAsOfInto(nil, t1, machine.Applied(), &cut); err != nil {
		t.Fatalf("DataReadCutAsOfInto: %v", err)
	}
	defer cut.Close()

	if !machine.OwnsAsOfReadCut(&cut) {
		t.Fatal("OwnsAsOfReadCut = false, want true")
	}
	if cut.BaseDataCut() == nil {
		t.Fatal("BaseDataCut = nil, want non-nil")
	}

	type undoEntry struct {
		before  string
		existed bool
	}
	got := make(map[string]undoEntry)
	if err := cut.ForEachUndoAbove(1, func(key, before []byte, existed bool) error {
		k := string(key)
		if _, dup := got[k]; dup {
			t.Fatalf("duplicate undo visit for key %q", k)
		}
		got[k] = undoEntry{before: string(before), existed: existed}
		return nil
	}); err != nil {
		t.Fatalf("ForEachUndoAbove: %v", err)
	}

	if _, ok := got["asof-0"]; ok {
		t.Fatalf("untouched key asof-0 appeared in undo entries: %+v", got["asof-0"])
	}
	u1, ok := got["asof-1"]
	if !ok || !u1.existed || u1.before == "" {
		t.Fatalf("asof-1 undo = %+v (ok=%t), want existed=true non-empty before-image", u1, ok)
	}
	u2, ok := got["asof-2"]
	if !ok || !u2.existed {
		t.Fatalf("asof-2 undo = %+v (ok=%t), want existed=true", u2, ok)
	}
	want2, found2, err := cut.AppendRaw(1, []byte("asof-2"), nil)
	if err != nil || !found2 || string(want2) != u2.before {
		t.Fatalf("asof-2 undo=%q AppendRaw=(%q,%t,%v)", u2.before, string(want2), found2, err)
	}
	u3, ok := got["asof-3"]
	if !ok || u3.existed {
		t.Fatalf("asof-3 undo = %+v (ok=%t), want existed=false", u3, ok)
	}

	// Undo byte limit enforcement: a tight undoLimit must return *AsOfUndoBoundError.
	bounded := AsOfReadCut{undoLimit: beforeImageRecordHeader + 4}
	if err := machine.DataReadCutAsOfInto(nil, t1, machine.Applied(), &bounded); err != nil {
		t.Fatalf("bounded DataReadCutAsOfInto: %v", err)
	}
	defer bounded.Close()
	err = bounded.ForEachUndoAbove(1, func(key, before []byte, existed bool) error { return nil })
	var boundErr *AsOfUndoBoundError
	if !errors.As(err, &boundErr) {
		t.Fatalf("bounded ForEachUndoAbove err = %v, want *AsOfUndoBoundError", err)
	}

	var empty AsOfReadCut
	if machine.OwnsAsOfReadCut(&empty) {
		t.Fatal("OwnsAsOfReadCut(empty) = true, want false")
	}
	if empty.BaseDataCut() != nil {
		t.Fatal("empty.BaseDataCut() != nil")
	}
	if empty.Timestamp() != (hlc.Timestamp{}) {
		t.Fatal("empty.Timestamp() != zero")
	}
}
