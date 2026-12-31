package query

import (
	"testing"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

func TestColumnWindowBindInvalidRowsFrameR2(t *testing.T) {
	cases := []struct {
		name  string
		start sqlast.WindowFrameBoundKind
		low   int
		end   sqlast.WindowFrameBoundKind
		high  int
		want  bool
	}{
		{"preceding_inverted", sqlast.WindowPreceding, 1, sqlast.WindowPreceding, 2, false},
		{"preceding_valid", sqlast.WindowPreceding, 2, sqlast.WindowPreceding, 1, true},
		{"preceding_equal", sqlast.WindowPreceding, 2, sqlast.WindowPreceding, 2, true},
		{"following_inverted", sqlast.WindowFollowing, 2, sqlast.WindowFollowing, 1, false},
		{"following_valid", sqlast.WindowFollowing, 1, sqlast.WindowFollowing, 2, true},
		{"following_equal", sqlast.WindowFollowing, 2, sqlast.WindowFollowing, 2, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w := colWindows{
				specs: []colWindowSpec{{}},
				calls: []colWindow{{
					kind: sqlast.WindowSum,
					frame: colFrame{
						unit:  sqlast.WindowFrameRows,
						start: tc.start,
						end:   tc.end,
						low:   colCount{n: tc.low},
						high:  colCount{n: tc.high},
					},
				}},
			}
			w.inner = &colBlock{}
			w.block = &colBlock{}
			if got := w.bind(&colRun{}); got != tc.want {
				t.Fatalf("bind() = %v, want %v", got, tc.want)
			}
		})
	}
}
