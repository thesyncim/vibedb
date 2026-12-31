package pgwire

import (
	"errors"
	"math"
	"testing"

	"github.com/thesyncim/vibedb/query"
)

func TestAppendCopyBinaryCellIntRange(t *testing.T) {
	cases := []struct {
		name    string
		kind    copyBinaryKind
		val     int64
		wantErr bool
	}{
		{"int2_min_ok", copyBinInt2, math.MinInt16, false},
		{"int2_max_ok", copyBinInt2, math.MaxInt16, false},
		{"int2_underflow", copyBinInt2, math.MinInt16 - 1, true},
		{"int2_overflow", copyBinInt2, math.MaxInt16 + 1, true},
		{"int4_min_ok", copyBinInt4, math.MinInt32, false},
		{"int4_max_ok", copyBinInt4, math.MaxInt32, false},
		{"int4_underflow", copyBinInt4, math.MinInt32 - 1, true},
		{"int4_overflow", copyBinInt4, math.MaxInt32 + 1, true},
	}
	var dst, scratch []byte
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := appendCopyBinaryCell(dst[:0], scratch[:0], query.Int64Cell(tc.val), tc.kind)
			if tc.wantErr {
				var pgErr *pgError
				if !errors.As(err, &pgErr) || pgErr.code != sqlstateNumericValueOutOfRange {
					t.Fatalf("got err=%v, want SQLSTATE %s", err, sqlstateNumericValueOutOfRange)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected err=%v", err)
			}
		})
	}
}
