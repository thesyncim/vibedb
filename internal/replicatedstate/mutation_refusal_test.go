package replicatedstate

import (
	"bytes"
	"testing"

	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/replication"
)

func TestMutationRefusalCodecRoundTrip(t *testing.T) {
	var in MutationRefusal
	in.Relation = 3
	in.RowIndex = 42
	in.Code = ResultNotNullViolation
	in.SQLState = SQLStateNotNullViolation
	in.SetDetailString("email")

	buf := make([]byte, 0, MaxMutationRefusalBytes)
	var err error
	buf, err = AppendMutationRefusal(buf[:0], in)
	if err != nil {
		t.Fatal(err)
	}
	got, err := OpenMutationRefusal(buf)
	if err != nil {
		t.Fatal(err)
	}
	if got.Relation != 3 || got.RowIndex != 42 || got.Code != ResultNotNullViolation ||
		got.SQLState != SQLStateNotNullViolation || got.DetailString() != "email" {
		t.Fatalf("round-trip mismatch: %+v (%q)", got, got.DetailString())
	}

	if _, err := OpenMutationRefusal(buf[:4]); err == nil {
		t.Fatal("expected error for short refusal")
	}
	bad := bytes.Clone(buf)
	bad[15] = MaxMutationRefusalDetailBytes + 1
	if _, err := OpenMutationRefusal(bad); err == nil {
		t.Fatal("expected error for oversized detailLen")
	}
}

type detailedRefusalValidator struct {
	sqlstate [5]byte
	detail   string
	result   MutationValidation
	rejectOn []byte
}

func (v *detailedRefusalValidator) ValidatePut(key, value []byte) MutationValidation {
	return v.ValidatePutDetailed(key, value, nil, nil)
}

func (v *detailedRefusalValidator) ValidatePutDetailed(key, value []byte, _ *hlc.StatementTimes, refusal *MutationRefusal) MutationValidation {
	if len(v.rejectOn) > 0 && bytes.Equal(key, v.rejectOn) {
		if refusal != nil {
			refusal.SQLState = v.sqlstate
			refusal.SetDetailString(v.detail)
		}
		return v.result
	}
	return MutationValidationAccept
}

func (v *detailedRefusalValidator) ValidateDelete(_, _ []byte, _ bool) MutationValidation {
	return MutationValidationAccept
}

func encodeTestCmd(t *testing.T, cmd replication.Command) []byte {
	t.Helper()
	encoded, err := replication.AppendCommand(nil, cmd)
	if err != nil {
		t.Fatal(err)
	}
	return encoded
}

func TestMachineRefusalRowIndexSQLStateAndReturnDocDeterminism(t *testing.T) {
	v := &detailedRefusalValidator{
		sqlstate: SQLStateCheckViolation,
		detail:   "qty_positive",
		result:   MutationValidationType,
		rejectOn: []byte("k2"),
	}
	f1 := newValidatedMachineFixture(t, v, nil)
	f2 := newValidatedMachineFixture(t, v, nil)
	for _, f := range []*machineFixture{&f1, &f2} {
		if _, err := f.machine.InstallSnapshot(f.bootstrap); err != nil {
			t.Fatal(err)
		}
		applySessionOpen(t, f.machine, 2, commandValue(f.binding, 1))
	}

	var returned []ReturnedRow
	var returnedArena []byte
	f1.machine.SetReturnedRowObserver(func(row ReturnedRow) {
		start := len(returnedArena)
		returnedArena = append(returnedArena, row.Doc...)
		returned = append(returned, ReturnedRow{
			Relation: row.Relation,
			RowIndex: row.RowIndex,
			Doc:      returnedArena[start:len(returnedArena)],
		})
	})

	// Sequence 2: apply two puts with ReturnDoc=true.
	cmd := commandValue(f1.binding, 1)
	cmd.Batches = []replication.RelationMutationBatch{
		{
			Relation: 1,
			Mutations: []replication.Mutation{
				{Kind: replication.MutationPutAbsent, Key: []byte("k0"), Value: []byte(`{"id":"k0","v":1}`), ReturnDoc: true},
				{Kind: replication.MutationPutAbsent, Key: []byte("k1"), Value: []byte(`{"id":"k1","v":2}`), ReturnDoc: true},
			},
		},
	}
	cmdBytes := encodeTestCmd(t, cmd)
	if _, err := f1.machine.ApplyNormal(normalMeta(3), cmdBytes); err != nil {
		t.Fatal(err)
	}
	if _, err := f2.machine.ApplyNormal(normalMeta(3), cmdBytes); err != nil {
		t.Fatal(err)
	}
	if code := completionResultCode(t, f1.machine, cmdBytes); code != ResultApplied {
		t.Fatalf("seed code = %d, want ResultApplied", code)
	}
	if len(returned) != 2 || returned[0].RowIndex != 0 || returned[1].RowIndex != 1 {
		t.Fatalf("unexpected returned rows: %+v", returned)
	}
	if string(returned[0].Doc) != `{"id":"k0","v":1}` || string(returned[1].Doc) != `{"id":"k1","v":2}` {
		t.Fatalf("unexpected returned docs: %q %q", returned[0].Doc, returned[1].Doc)
	}

	// Sequence 3: refusal at ordinal 1 (second row in batch) reports exact RowIndex, SQLSTATE, and constraint name.
	bad := commandValue(f1.binding, 2)
	bad.Batches = []replication.RelationMutationBatch{
		{
			Relation: 1,
			Mutations: []replication.Mutation{
				{Kind: replication.MutationPutAbsent, Key: []byte("k3"), Value: []byte(`{"id":"k3","v":3}`)},
				{Kind: replication.MutationPutAbsent, Key: []byte("k2"), Value: []byte(`{"id":"k2","v":-1}`)},
			},
		},
	}
	badBytes := encodeTestCmd(t, bad)
	if _, err := f1.machine.ApplyNormal(normalMeta(4), badBytes); err != nil {
		t.Fatal(err)
	}
	if _, err := f2.machine.ApplyNormal(normalMeta(4), badBytes); err != nil {
		t.Fatal(err)
	}
	if code := completionResultCode(t, f1.machine, badBytes); code != ResultTypeViolation {
		t.Fatalf("bad code = %d, want ResultTypeViolation", code)
	}
	r1, ok1 := f1.machine.LastMutationRefusal()
	r2, ok2 := f2.machine.LastMutationRefusal()
	if !ok1 || !ok2 || r1 != r2 {
		t.Fatalf("refusal mismatch: ok1=%v r1=%+v ok2=%v r2=%+v", ok1, r1, ok2, r2)
	}
	if r1.Relation != 1 || r1.RowIndex != 1 || r1.Code != ResultTypeViolation ||
		r1.SQLState != SQLStateCheckViolation || r1.DetailString() != "qty_positive" {
		t.Fatalf("unexpected refusal: %+v (%q)", r1, r1.DetailString())
	}

	// Sequence 4: duplicate key refusal on MutationPutAbsent reports RowIndex=1 and 23505.
	dup := commandValue(f1.binding, 3)
	dup.Batches = []replication.RelationMutationBatch{
		{
			Relation: 1,
			Mutations: []replication.Mutation{
				{Kind: replication.MutationPutAbsent, Key: []byte("k4"), Value: []byte(`{"id":"k4","v":4}`)},
				{Kind: replication.MutationPutAbsent, Key: []byte("k1"), Value: []byte(`{"id":"k1","v":9}`)},
			},
		},
	}
	dupBytes := encodeTestCmd(t, dup)
	if _, err := f1.machine.ApplyNormal(normalMeta(5), dupBytes); err != nil {
		t.Fatal(err)
	}
	if _, err := f2.machine.ApplyNormal(normalMeta(5), dupBytes); err != nil {
		t.Fatal(err)
	}
	if code := completionResultCode(t, f1.machine, dupBytes); code != ResultKeyExists {
		t.Fatalf("dup code = %d, want ResultKeyExists", code)
	}
	rDup, ok := f1.machine.LastMutationRefusal()
	if !ok || rDup.RowIndex != 1 || rDup.Code != ResultKeyExists || rDup.SQLState != SQLStateUniqueViolation {
		t.Fatalf("unexpected dup refusal: ok=%v %+v", ok, rDup)
	}

	// Sequence 5: delete with ReturnDoc=true reports the deleted preimage.
	returned = returned[:0]
	returnedArena = returnedArena[:0]
	del := commandValue(f1.binding, 4)
	del.Batches = []replication.RelationMutationBatch{
		{
			Relation: 1,
			Mutations: []replication.Mutation{
				{Kind: replication.MutationDelete, Key: []byte("k0"), ReturnDoc: true},
			},
		},
	}
	delBytes := encodeTestCmd(t, del)
	if _, err := f1.machine.ApplyNormal(normalMeta(6), delBytes); err != nil {
		t.Fatal(err)
	}
	if _, err := f2.machine.ApplyNormal(normalMeta(6), delBytes); err != nil {
		t.Fatal(err)
	}
	if len(returned) != 1 || returned[0].RowIndex != 0 || string(returned[0].Doc) != `{"id":"k0","v":1}` {
		t.Fatalf("unexpected deleted returned rows: %+v", returned)
	}

	// Data-chain digests remain strictly identical between replicas.
	if f1.machine.state.DataChainDigest != f2.machine.state.DataChainDigest {
		t.Fatalf("data chain digest diverged: %x vs %x", f1.machine.state.DataChainDigest, f2.machine.state.DataChainDigest)
	}
}
