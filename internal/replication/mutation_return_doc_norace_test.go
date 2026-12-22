//go:build !race

package replication

import "testing"

func TestMutationReturnDocFlagZeroAllocs(t *testing.T) {
	cmd := testCommand()
	cmd.Batches = []RelationMutationBatch{
		{
			Relation: 1,
			Mutations: []Mutation{
				{Kind: MutationPutAbsent, Key: []byte("k1"), Value: []byte(`{"id":"k1"}`), ReturnDoc: true},
			},
		},
	}
	buf := make([]byte, 0, MaxCommandBytes)
	var err error
	buf, err = AppendCommand(buf[:0], cmd)
	if err != nil {
		t.Fatal(err)
	}
	run := func() {
		buf, err = AppendCommand(buf[:0], cmd)
		if err != nil {
			t.Fatal(err)
		}
		view, err := OpenCommand(buf)
		if err != nil {
			t.Fatal(err)
		}
		batches := view.RelationBatches()
		if !batches.Next() {
			t.Fatal("missing batch")
		}
		it := batches.Batch().Mutations()
		if !it.Next() || !it.Mutation().ReturnDoc {
			t.Fatal("missing ReturnDoc")
		}
	}
	run()
	if allocs := testing.AllocsPerRun(100, run); allocs != 0 {
		t.Fatalf("ReturnDoc encode+decode allocs = %v, want 0", allocs)
	}
}
