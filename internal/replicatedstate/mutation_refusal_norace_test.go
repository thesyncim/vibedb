//go:build !race

package replicatedstate

import "testing"

func TestMutationRefusalCodecZeroAllocs(t *testing.T) {
	var in MutationRefusal
	in.Relation = 3
	in.RowIndex = 42
	in.Code = ResultNotNullViolation
	in.SQLState = SQLStateNotNullViolation
	in.SetDetailString("email")

	buf := make([]byte, 0, MaxMutationRefusalBytes)
	run := func() {
		var err error
		buf, err = AppendMutationRefusal(buf[:0], in)
		if err != nil {
			t.Fatal(err)
		}
		out, err := OpenMutationRefusal(buf)
		if err != nil || out.RowIndex != 42 || out.SQLState != SQLStateNotNullViolation {
			t.Fatalf("bad decode: %+v err=%v", out, err)
		}
	}
	run()
	if allocs := testing.AllocsPerRun(100, run); allocs != 0 {
		t.Fatalf("MutationRefusal encode+decode allocs = %v, want 0", allocs)
	}
}
