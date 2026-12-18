package gateway

import (
	"fmt"
	"maps"
	"strconv"
	"testing"

	"github.com/thesyncim/vibedb/pgwire"
)

// Every page contains false misses when probing against other pages.
// Only rows < 32 are unmatched. WHERE must run after all ON decisions.
func TestDistributedStreamOuter(t *testing.T) {
	const n = 2*readPageRows + 1
	s, _ := prepareStreamSelect(t, n)
	for _, tc := range []struct {
		kind, where          string
		left, right, matched int
	}{
		{"LEFT", "", 32, 0, n - 32},
		{"RIGHT", "", 0, 32, n - 32},
		{"FULL", "", 32, 32, n - 32},
		{"LEFT", " WHERE b.n IS NULL", 32, 0, 0},
		{"FULL", " WHERE a.n IS NULL", 0, 32, 0},
	} {
		text := fmt.Sprintf("SELECT a.n,b.n FROM messages a %s JOIN messages b ON a.n=b.n AND a.n>=32%s", tc.kind, tc.where)
		t.Run(text, func(t *testing.T) {
			st, err := s.Prepare(t.Context(), text)
			if err != nil {
				t.Fatal(err)
			}
			defer st.Close()
			for range 2 {
				var rows pgwire.BackendRows
				rows.AllowStreaming(true)
				if err := st.QueryInto(t.Context(), nil, &rows); err != nil {
					t.Fatal(err)
				}
				if !s.stmtCtxActive {
					t.Fatal("materialized")
				}
				seen := make(map[[2]int]bool)
				var left, right, matched int
				for rows.Next() {
					pair := [2]int{-1, -1}
					for i := range pair {
						raw := string(rows.Cell(i).JSON())
						if raw == "null" || raw == "" {
							continue
						}
						v, err := strconv.Atoi(raw)
						if err != nil || v < 0 || v >= n {
							t.Fatalf("invalid value %q", raw)
						}
						pair[i] = v
					}
					if seen[pair] {
						t.Fatalf("duplicate pair %v", pair)
					}
					seen[pair] = true
					switch {
					case pair[0] == pair[1] && pair[0] >= 32:
						matched++
					case pair[0] >= 0 && pair[0] < 32 && pair[1] == -1:
						left++
					case pair[1] >= 0 && pair[1] < 32 && pair[0] == -1:
						right++
					default:
						t.Fatalf("bad pair %v", pair)
					}
				}
				if err := rows.Close(); err != nil {
					t.Fatal(err)
				}
				if left != tc.left || right != tc.right || matched != tc.matched {
					t.Fatalf("left=%d right=%d matched=%d", left, right, matched)
				}
			}
		})
	}
}

func BenchmarkDistributedStreamOuter(b *testing.B) {
	s, _ := prepareStreamSelect(b, 65)
	st, err := s.Prepare(b.Context(), "SELECT a.n,b.n FROM messages a FULL JOIN messages b ON a.n=b.n AND a.n>=32")
	if err != nil {
		b.Fatal(err)
	}
	defer st.Close()
	for _, tc := range []struct {
		name   string
		stream bool
	}{{"materialized", false}, {"paged", true}} {
		b.Run(tc.name, func(b *testing.B) {
			var rows pgwire.BackendRows
			rows.AllowStreaming(tc.stream)
			b.ReportAllocs()
			for b.Loop() {
				if err := st.QueryInto(b.Context(), nil, &rows); err != nil {
					b.Fatal(err)
				}
				n := 0
				for rows.Next() {
					n++
				}
				if err := rows.Close(); err != nil {
					b.Fatal(err)
				}
				if n != 97 {
					b.Fatal(n)
				}
			}

		})
	}
}

func TestDistributedStreamOuterOverflow(t *testing.T) {
	s, _ := prepareStreamSelect(t, 131)
	st, err := s.Prepare(t.Context(), "SELECT a.n,b.n FROM messages a FULL JOIN messages b ON a.n=b.n AND a.n>=2 WHERE a.n IS NULL")
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	var rows pgwire.BackendRows
	rows.AllowStreaming(true)
	if err := st.QueryInto(t.Context(), nil, &rows); err != nil {
		t.Fatal(err)
	}
	seen := 0
	for rows.Next() {
		v, ok := rows.Cell(1).Float64()
		if !ok || (v != 0 && v != 1) {
			t.Fatalf("bad unmatched row %v", v)
		}
		seen++
	}
	if err := rows.Close(); err != nil || seen != 2 {
		t.Fatal(seen, err)
	}
}

func TestDistributedStreamOuterPageBoundary(t *testing.T) {
	for _, n := range []int{0, 1, 13, readPageRows, readPageRows + 1} {
		t.Run(strconv.Itoa(n), func(t *testing.T) {
			s, _ := prepareStreamSelect(t, n)
			for _, kind := range []string{"INNER", "LEFT", "RIGHT", "FULL"} {
				st, err := s.Prepare(t.Context(), "SELECT a.n,b.n FROM messages a "+kind+" JOIN messages b ON a.n=b.n AND a.n>=5")
				if err != nil {
					t.Fatal(err)
				}
				defer st.Close()
				run := func(paged bool) map[[2]string]int {
					var rows pgwire.BackendRows
					rows.AllowStreaming(paged)
					if err := st.QueryInto(t.Context(), nil, &rows); err != nil {
						t.Fatal(err)
					}
					got := map[[2]string]int{}
					for rows.Next() {
						got[[2]string{string(rows.Cell(0).JSON()), string(rows.Cell(1).JSON())}]++
					}
					if err := rows.Close(); err != nil {
						t.Fatal(err)
					}
					return got
				}
				if want, got := run(false), run(true); !maps.Equal(got, want) {
					t.Fatalf("%s got %v want %v", kind, got, want)
				}
			}
		})
	}
}
