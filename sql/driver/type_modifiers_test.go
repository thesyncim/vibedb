package driver

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"math/rand/v2"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibejson/x/byteview"
)

// The expected values are PostgreSQL 16's.
func TestTypeModifiersAssignLikePostgreSQL(t *testing.T) {
	ctx := context.Background()
	for _, temp := range []string{"", "TEMP "} {
		t.Run("table="+temp, func(t *testing.T) {
			db, err := Open(filepath.Join(t.TempDir(), "typmod.vdb"))
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			s, err := db.NewSession(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			if _, err := s.Exec(ctx, `CREATE `+temp+`TABLE t (id INT PRIMARY KEY, v VARCHAR(3), c CHAR(3), b CHAR,
				n NUMERIC(5,2), m NUMERIC(3,-2), s NUMERIC(2,5), q DECIMAL(4), u NUMERIC)`); err != nil {
				t.Fatal(err)
			}
			for i, tc := range []struct{ col, in, want string }{
				{"v", `'abc'`, `abc`},
				{"v", `'abc   '`, `abc`},
				{"v", `'ab   '`, `ab `},
				{"v", `'éèê'`, `éèê`},
				{"v", `'abcd'`, `22001`},
				{"v", `'éèêë'`, `22001`},
				{"v", `''`, ``},
				{"c", `'ab     '`, `ab`},
				{"c", `'abcd'`, `22001`},
				{"b", `'xy'`, `22001`},
				{"b", `'x '`, `x`},
				{"n", `1.005`, `1.01`},
				{"n", `-1.005`, `-1.01`},
				{"n", `999.994`, `999.99`},
				{"n", `999.995`, `22003`},
				{"n", `1e5`, `22003`},
				{"n", `1e-9`, `0.00`},
				{"n", `-0.001`, `0.00`},
				{"n", `1.5e2`, `150.00`},
				{"n", `7`, `7.00`},
				{"n", `'7.1'`, `7.10`},
				{"n", `' +.5 '`, `0.50`},
				{"n", `'seven'`, `22P02`},
				{"m", `1249`, `1200`},
				{"m", `-1250`, `-1300`},
				{"m", `49`, `0`},
				{"m", `99950`, `22003`},
				{"s", `0.00012`, `0.00012`},
				{"s", `0`, `0.00000`},
				{"s", `0.001`, `22003`},
				{"q", `12.5`, `13`},
				{"q", `12345`, `22003`},
				{"u", `1.50`, `1.50`},
				{"u", `'1.50'`, `1.50`},
				{"u", `'12e2'`, `1200`},
			} {
				_, err := s.Exec(ctx, fmt.Sprintf(`INSERT INTO t (id, %s) VALUES (%d, %s)`, tc.col, i, tc.in))
				var state interface{ SQLState() string }
				if errors.As(err, &state) {
					if state.SQLState() != tc.want {
						t.Errorf("%s = %s: %v (%s), want %s", tc.col, tc.in, err, state.SQLState(), tc.want)
					}
					continue
				}
				if err != nil {
					t.Errorf("%s = %s: %v, want %s", tc.col, tc.in, err, tc.want)
					continue
				}
				cur, err := s.Query(ctx, fmt.Sprintf(`SELECT %s::text FROM t WHERE id = %d`, tc.col, i))
				if err != nil {
					t.Fatal(err)
				}
				if !cur.Next() {
					t.Fatalf("%s = %s: no row", tc.col, tc.in)
				}
				got, _ := cur.Cell(0).Text()
				if got != tc.want {
					t.Errorf("%s = %s stored %q, want %q", tc.col, tc.in, got, tc.want)
				}
				cur.Close()
			}
			if _, err := s.Exec(ctx, `UPDATE t SET n = n * 1000 WHERE n = 150`); err == nil {
				t.Error("UPDATE past the precision succeeded")
			}
		})
	}
}

func TestAppendRoundedDecimalMatchesExactArithmetic(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	half := big.NewRat(1, 2)
	for range 200_000 {
		var src strings.Builder
		if rng.IntN(2) == 0 {
			src.WriteByte('-')
		}
		digits := func(n int) {
			for range n {
				src.WriteByte("0123456789999"[rng.IntN(13)])
			}
		}
		if rng.IntN(3) == 0 {
			src.WriteByte('0')
		} else {
			src.WriteByte("123456789"[rng.IntN(9)])
			digits(rng.IntN(6))
		}
		if rng.IntN(3) != 0 {
			src.WriteByte('.')
			digits(1 + rng.IntN(7))
		}
		if rng.IntN(3) == 0 {
			fmt.Fprintf(&src, "e%d", rng.IntN(13)-6)
		}
		precision := 1 + rng.IntN(12)
		scale := rng.IntN(16) - 4

		// round(|x| * 10^scale) with ties up, then the sign.
		x, _ := new(big.Rat).SetString(src.String())
		unit := new(big.Rat).SetInt(new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(max(scale, -scale))), nil))
		if scale < 0 {
			unit.Inv(unit)
		}
		scaled := new(big.Rat).Mul(new(big.Rat).Abs(x), unit)
		scaled.Add(scaled, half)
		whole := new(big.Int).Quo(scaled.Num(), scaled.Denom())
		fits := len(whole.String()) <= precision || whole.Sign() == 0
		want := new(big.Rat).Quo(new(big.Rat).SetInt(whole), unit)
		if x.Sign() < 0 {
			want.Neg(want)
		}

		out, n, ok := appendRoundedDecimal(nil, []byte(src.String()), scale, precision)
		if ok = ok && n <= precision-scale; ok != fits {
			t.Fatalf("NUMERIC(%d,%d) of %s: fits=%v, want %v", precision, scale, src.String(), ok, fits)
		}
		if ok && string(out) != want.FloatString(max(scale, 0)) {
			t.Fatalf("NUMERIC(%d,%d) of %s = %s, want %s", precision, scale, src.String(), out, want.FloatString(max(scale, 0)))
		}
	}
}

func TestFlatInsertKeepsModifiersOnTheFastPath(t *testing.T) {
	f := flatInsertField{key: "v", textLimit: 3}
	for text, fast := range map[string]bool{"abc": true, "abcd": false, "éè": false} {
		if out, ok := appendFlatString(nil, text, &f); ok != fast {
			t.Errorf("%q: fast=%v (%s)", text, ok, out)
		}
	}
	n := flatInsertField{typedKind: typedNumeric, numeric: typedColumn{kind: typedNumeric, dim: numericModifier(5, 2)}}
	for v, want := range map[float64]string{1.005: "1.01", 150: "150.00", 999.995: "", -0.001: "0.00"} {
		if out, ok := appendFlatFloat(nil, v, &n); string(out) != want || ok != (want != "") {
			t.Errorf("%v: %q %v, want %q", v, out, ok, want)
		}
	}
	buf := make([]byte, 0, 64)
	if n := testing.AllocsPerRun(100, func() {
		buf, _ = cutTextInto(buf[:0], "abc   ")
	}); n != 0 {
		t.Errorf("cutting spaces allocates %v times", n)
	}
}

func cutTextInto(dst []byte, text string) ([]byte, error) {
	cut, err := (&typedColumn{kind: typedVarchar, dim: 3}).cutText(byteview.Bytes(text))
	return append(dst, cut...), err
}
