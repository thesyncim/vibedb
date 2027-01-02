package query

import (
	"slices"
	"testing"
)

func TestSQLDistinctOnRunBoundaries(t *testing.T) {
	// The first and third rows tie on every sort term but differ in their
	// JSON spelling. The second row's key differs by one at 2^53.
	docs := []string{
		`{"id":91,"n":9007199254740993.0,"k":"a\"b","score":4}`,
		`{"id":21,"n":9007199254740992,"k":"a\u0022b","score":9}`,
		`{"id":18,"n":9007199254740993,"k":"a\u0022b","score":4}`,
		`{"id":45,"n":9007199254740992.0,"k":"a\"b","score":7}`,
		`{"id":57,"n":null,"k":"a\"b","score":2}`,
		`{"id":53,"k":"a\u0022b","score":5}`,
		`{"id":31,"n":1.20,"k":"z","score":8}`,
		`{"id":36,"n":12e-1,"k":"z","score":1}`,
		`{"id":64,"n":1.2,"k":null,"score":7}`,
		`{"id":61,"n":1.200,"score":6}`,
		`{"id":11,"n":-0.00,"k":"z","score":3}`,
		`{"id":12,"n":0,"k":"z","score":6}`,
	}
	for _, tc := range []struct {
		name string
		sql  string
		want []string
	}{
		{
			"exact_numbers",
			`SELECT DISTINCT ON (n) id, n FROM docs ORDER BY n ASC NULLS FIRST, score DESC`,
			[]string{"53|null", "12|0", "31|1.20", "21|9007199254740992", "91|9007199254740993.0"},
		},
		{
			"decoded_text",
			`SELECT DISTINCT ON (k) id FROM docs ORDER BY k ASC NULLS FIRST, score ASC`,
			[]string{"61", "57", "36"},
		},
		{
			"permuted_hidden_keys",
			`SELECT DISTINCT ON (n, k) id FROM docs ORDER BY k DESC NULLS LAST, n ASC NULLS FIRST, score DESC`,
			[]string{"12", "31", "53", "21", "91", "64"},
		},
		{
			"unordered_exact_numbers",
			`SELECT DISTINCT ON (n) id FROM docs`,
			[]string{"91", "21", "57", "31", "11"},
		},
		{
			"unordered_nonadjacent_keys",
			`SELECT DISTINCT ON (n, k) id FROM docs`,
			[]string{"91", "21", "57", "31", "64", "11"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := tableFunctionRows(t, tc.sql, nil, docs...)
			if !slices.Equal(got, tc.want) {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
		})
	}
}

// Exercise the prefix handoff independently of the SQL sort. An order
// reversal can bring back a key from before the compacted prefix.
func TestDistinctRunPrefixHandoff(t *testing.T) {
	st, err := PrepareStatement(`SELECT DISTINCT ON (k) id FROM docs ORDER BY k, id`)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Release()
	d := st.distinctOn
	const n = 6
	var e Exec
	defer e.Release()
	r := &e.Result
	var budget intermediateBudget
	budget.limit = -1
	// Exhaust every six-row sequence over four keys, including duplicates
	// before and after the first reversal and both ascending and descending runs.
	for sequence := 0; sequence < 1<<(2*n); sequence++ {
		for _, w := range []PageWindow{{}, {skip: 1, left: 2, bounded: true}} {
			r.beginResultBudget(-1, -1)
			r.prepareNamedColumns([]string{"id", "k"}, n)
			r.RowCount = n
			var seen [4]bool
			var want [4]int
			num := 0
			for i := range n {
				k := sequence >> (2 * i) & 3
				r.Columns[0].Cells[i] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(i)}
				r.Columns[1].Cells[i] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(k)}
				if !seen[k] {
					seen[k] = true
					want[num] = i
					num++
				}
			}
			expected := want[min(num, w.skip):w.PageSize(num)]
			var charged int64
			got, err := d.reduce(&e, d.input.cursor(r), w, &budget, &charged, nil)
			if err != nil || got != len(expected) {
				t.Fatalf("case %x window %+v got %d rows, want %v, err %v", sequence, w, got, expected, err)
			}
			for i, id := range expected {
				if got, ok := r.Columns[0].Cells[i].Int64(); !ok || got != int64(id) {
					t.Fatalf("case %x window %+v row %d got %d, want %d", sequence, w, i, got, id)
				}
			}
			budget.release(charged)
			d.resetWorkingSlabs()
		}
	}
}
