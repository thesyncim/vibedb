package query

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

func TestExactAggregatesSurviveDurableParallelSpill(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "exact-aggregate-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	collection, err := durable.Create(file, durable.Options{
		Table: store.Options{ChunkDocuments: 8},
	})
	if err != nil {
		t.Fatal(err)
	}

	segment := &store.Segment{}
	const groups = 128
	for group := range groups {
		label := fmt.Sprintf("group-%03d-%s", group, strings.Repeat("x", 1024))
		for row, number := range []string{"9007199254740993", "-9007199254740992"} {
			document := []byte(fmt.Sprintf(`{"g":%q,"n":%s}`, label, number))
			if _, err := segment.Append(document); err != nil {
				t.Fatal(err)
			}
			if _, err := collection.Put(
				[]byte(fmt.Sprintf("k-%03d-%d", group, row)), document,
			); err != nil {
				t.Fatal(err)
			}
		}
	}
	snapshot, err := collection.Snapshot()
	if err != nil {
		t.Fatal(err)
	}

	query := Select(
		Path("g"), Sum("n"), Avg("n"), Min("n"), Max("n"),
	).GroupBy("g").OrderBy("g", Asc)
	want, err := query.Run(FromSegment(segment))
	if err != nil {
		t.Fatal(err)
	}
	exec := Exec{Options: ExecOptions{
		Workers: 4, BatchRows: 7, BatchBytes: 16 << 10,
		MemoryBytes: 64 << 10, AggregateBytes: 32 << 20,
		SpillDirectory: t.TempDir(),
	}}
	if err := query.RunInto(&exec, FromFile(snapshot)); err != nil {
		t.Fatal(err)
	}
	if exec.Stats.Workers != 4 || exec.Stats.Batches < 2 ||
		exec.Stats.SpillRuns == 0 || exec.Stats.SpilledBytes == 0 {
		t.Fatalf("parallel spill path not exercised: %+v", exec.Stats)
	}

	// Durable results own every byte, including exact aggregate encodings.
	if err := snapshot.Close(); err != nil {
		t.Fatal(err)
	}
	if err := collection.Close(); err != nil {
		t.Fatal(err)
	}
	assertResultJSONEqual(t, exec.Result, want)
	assertColumnJSON(t, exec.Result, "sum(n)", repeatString("1", groups)...)
	assertColumnJSON(t, exec.Result, "avg(n)", repeatString("0.50000000000000000000", groups)...)
	assertColumnJSON(t, exec.Result, "min(n)", repeatString("-9007199254740992", groups)...)
	assertColumnJSON(t, exec.Result, "max(n)", repeatString("9007199254740993", groups)...)
}

// TestMixedScaleAggregatesSurviveDurableParallelSpill carries numeric display
// scales through worker partials, spill runs and their merge: each group
// sums 1.50, 2.250 and 3 as PostgreSQL does, to 6.750, and averages them to
// 2.2500000000000000.
func TestMixedScaleAggregatesSurviveDurableParallelSpill(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "scale-aggregate-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	collection, err := durable.Create(file, durable.Options{
		Table: store.Options{ChunkDocuments: 8},
	})
	if err != nil {
		t.Fatal(err)
	}
	const groups = 128
	for group := range groups {
		label := fmt.Sprintf("group-%03d-%s", group, strings.Repeat("x", 1024))
		for row, number := range []string{"1.50", "3", "2.250"} {
			document := []byte(fmt.Sprintf(`{"g":%q,"n":%s}`, label, number))
			if _, err := collection.Put(
				[]byte(fmt.Sprintf("k-%d-%03d", row, group)), document,
			); err != nil {
				t.Fatal(err)
			}
		}
	}
	snapshot, err := collection.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snapshot.Close()
	query := Select(Path("g"), Sum("n"), Avg("n")).GroupBy("g").OrderBy("g", Asc)
	exec := Exec{Options: ExecOptions{
		Workers: 4, BatchRows: 7, BatchBytes: 16 << 10,
		MemoryBytes: 64 << 10, AggregateBytes: 32 << 20,
		SpillDirectory: t.TempDir(),
	}}
	defer exec.Release()
	if err := query.RunInto(&exec, FromFile(snapshot)); err != nil {
		t.Fatal(err)
	}
	if exec.Stats.Workers != 4 || exec.Stats.Batches < 2 ||
		exec.Stats.SpillRuns == 0 || exec.Stats.SpilledBytes == 0 {
		t.Fatalf("parallel spill path not exercised: %+v", exec.Stats)
	}
	assertColumnJSON(t, exec.Result, "sum(n)", repeatString("6.750", groups)...)
	assertColumnJSON(t, exec.Result, "avg(n)", repeatString("2.2500000000000000", groups)...)
}

func TestCorruptExactAggregateSpillReturnsError(t *testing.T) {
	tests := []struct {
		coeff string
		scale string
	}{
		{coeff: "not-a-number", scale: "0"},
		{coeff: "1", scale: "not-an-exponent"},
	}
	for _, tc := range tests {
		var buf []byte
		buf = binary.AppendVarint(buf, 0)     // count
		buf = binary.AppendUvarint(buf, 0)    // display scale
		buf = append(buf, spillAggModeNumber) // mode = numberAcc
		buf = binary.AppendVarint(buf, 1)     // n
		buf = append(buf, spillNumFlagSumSet|spillNumFlagSumIsBig)
		buf = appendSpillString(buf, tc.coeff)
		buf = appendSpillString(buf, tc.scale)
		buf = appendSpillScalar(buf, scalar{}) // extreme

		var budget aggregateBudget
		budget.begin(defaultAggregateBytes)
		dec := spillDecoder{b: buf}
		if _, err := dec.readAgg(aggSum, &budget); !errors.Is(err, ErrSpillCorrupt) {
			t.Fatalf(
				"corrupt aggregate spill error = %v, want ErrSpillCorrupt",
				err,
			)
		}
	}
}

func repeatString(value string, n int) []string {
	values := make([]string, n)
	for i := range values {
		values[i] = value
	}
	return values
}

func assertResultJSONEqual(t testing.TB, got, want Result) {
	t.Helper()
	if got.RowCount != want.RowCount || len(got.Columns) != len(want.Columns) {
		t.Fatalf("result shape = %d rows/%d columns, want %d/%d",
			got.RowCount, len(got.Columns), want.RowCount, len(want.Columns))
	}
	for column := range want.Columns {
		if got.Columns[column].Header != want.Columns[column].Header {
			t.Fatalf("column %d header = %q, want %q",
				column, got.Columns[column].Header, want.Columns[column].Header)
		}
		for row := range want.Columns[column].Cells {
			gotJSON := got.Columns[column].Cells[row].JSON()
			wantJSON := want.Columns[column].Cells[row].JSON()
			if !equalBytes(gotJSON, wantJSON) {
				t.Fatalf("column %q row %d = %.160s, want %.160s",
					got.Columns[column].Header, row, gotJSON, wantJSON)
			}
		}
	}
}
