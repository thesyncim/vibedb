package histcheck

import "testing"

// TestCheckSerializablePhantomWriteSkew is the insert-into-scanned-range
// write skew: each transaction scans the other's range, sees it empty, and
// inserts into its own. Both committing is a cycle of predicate
// anti-dependencies; either one alone is serializable.
func TestCheckSerializablePhantomWriteSkew(t *testing.T) {
	skew := func(second Outcome) *TxnHistory {
		h := &TxnHistory{Txns: []TxnOp{
			{ID: 1, Outcome: OK, TS: ts(10), Scans: []Scan{{Prefix: "a/"}}, Writes: []Mutation{{Key: "b/1", Value: "t1"}}},
			{ID: 2, Outcome: second, Scans: []Scan{{Prefix: "b/"}}, Writes: []Mutation{{Key: "a/2", Value: "t2"}}},
		}}
		if second == OK {
			h.Txns[1].TS = ts(11)
		}
		return h
	}
	r, err := CheckSerializable(skew(OK))
	if err != nil {
		t.Fatal(err)
	}
	v, ok := r.First(NonSerializable)
	if !ok || len(v.Ops) != 2 {
		t.Fatalf("phantom write skew not reported: %+v", r)
	}
	if r, err = CheckSerializable(skew(Fail)); err != nil || len(r.Violations) != 0 {
		t.Fatalf("one committer reported: %+v, %v", r, err)
	}
}

// TestCheckSerializableScanSeesEarlierInsert: a scan that saw the other
// transaction's insert is ordered after it, so there is no cycle.
func TestCheckSerializableScanSeesEarlierInsert(t *testing.T) {
	h := &TxnHistory{Txns: []TxnOp{
		{ID: 1, Outcome: OK, TS: ts(10), Scans: []Scan{{Prefix: "a/"}}, Writes: []Mutation{{Key: "b/1", Value: "t1"}}},
		{ID: 2, Outcome: OK, TS: ts(11), Scans: []Scan{{Prefix: "b/", Observed: []Observation{{Key: "b/1", Value: "t1"}}}}, Writes: []Mutation{{Key: "a/2", Value: "t2"}}},
	}}
	r, err := CheckSerializable(h)
	if err != nil || len(r.Violations) != 0 {
		t.Fatalf("serial history reported: %+v, %v", r, err)
	}
}

// TestCheckSerializablePointWriteSkewAndAbortedRead covers point reads.
func TestCheckSerializablePointWriteSkewAndAbortedRead(t *testing.T) {
	h := &TxnHistory{Txns: []TxnOp{
		{ID: 1, Outcome: OK, TS: ts(1), Writes: []Mutation{{Key: "x", Value: "x0"}, {Key: "y", Value: "y0"}}},
		{ID: 2, Outcome: OK, TS: ts(5), Reads: []Observation{{Key: "x", Value: "x0"}, {Key: "y", Value: "y0"}}, Writes: []Mutation{{Key: "x", Value: "x2"}}},
		{ID: 3, Outcome: OK, TS: ts(6), Reads: []Observation{{Key: "x", Value: "x0"}, {Key: "y", Value: "y0"}}, Writes: []Mutation{{Key: "y", Value: "y3"}}},
		{ID: 4, Outcome: Fail, Writes: []Mutation{{Key: "z", Value: "z4"}}},
		{ID: 5, Outcome: OK, TS: ts(7), Reads: []Observation{{Key: "z", Value: "z4"}}, Writes: []Mutation{{Key: "w", Value: "w5"}}},
	}}
	r, err := CheckSerializable(h)
	if err != nil {
		t.Fatal(err)
	}
	if !r.Has(NonSerializable) || !r.Has(AbortedRead) {
		t.Fatalf("want write skew and aborted read: %+v", r)
	}
}

// TestCheckSerializableAbsentReadPlacedByReadTS: an absent read of a key
// with deletes is placed by the reader's snapshot, and refused without one.
func TestCheckSerializableAbsentReadPlacedByReadTS(t *testing.T) {
	h := &TxnHistory{Txns: []TxnOp{
		{ID: 1, Outcome: OK, TS: ts(1), Writes: []Mutation{{Key: "k", Value: "v1"}}},
		{ID: 2, Outcome: OK, TS: ts(5), Writes: []Mutation{{Key: "k", Delete: true}}},
		// The reader's snapshot at 7 includes the delete at 5.
		{ID: 3, Outcome: OK, TS: ts(9), ReadTS: ts(7), Reads: []Observation{{Key: "k", Absent: true}}, Writes: []Mutation{{Key: "j", Value: "j3"}}},
	}}
	if r, err := CheckSerializable(h); err != nil || len(r.Violations) != 0 {
		t.Fatalf("absent after the delete reported: %+v, %v", r, err)
	}
	h.Txns[2].ReadTS = ts(0)
	if _, err := CheckSerializable(h); err == nil {
		t.Fatal("absent read of a deleted key without a read timestamp accepted")
	}
}
