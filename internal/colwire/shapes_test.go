package colwire

import (
	"fmt"
	"math/rand"
	"strings"
	"testing"

	cw "github.com/thesyncim/vibedb/internal/colwire/colwiretest"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
)

// shapeValue is value i of a column holding documents of several shapes.
func shapeValue(rng *rand.Rand, i, kinds int) string {
	event := func() string {
		return fmt.Sprintf(`{"user":"user-%06d","type":"t%d","at":"2024-03-%02dT10:%02d:00Z","amount":%d.%02d,"ok":%v,"geo":{"lat":%d.5,"none":null}}`,
			rng.Intn(1e6), rng.Intn(5), 1+rng.Intn(28), rng.Intn(60), rng.Intn(900)-450, rng.Intn(100), rng.Intn(2) == 0, rng.Intn(90))
	}
	switch rng.Intn(kinds) {
	case 1:
		return fmt.Sprintf(`{"tags":["a%d","b"],"items":[{"sku":%d},{"sku":"x%d"}],"type":%d}`, rng.Intn(9), i, rng.Intn(4), i)
	case 2:
		return fmt.Sprintf(`{"type": %d, "geo": {"lat": "north"}, "e": {}, "f": []}`, rng.Uint64())
	case 3:
		return fmt.Sprintf(`[%d,[%d,true],{"k":null}]`, i, rng.Intn(3))
	case 4:
		return []string{`null`, `true`, `"word"`, `-0`, `1e400`, `12.50`, `{}`, `[]`}[rng.Intn(8)]
	case 5:
		return fmt.Sprintf(`{"user":"say \"%d\"","type":"\u00e9","amount":-0.0}`, rng.Intn(50))
	case 6:
		return fmt.Sprintf(`{"k%d":1}`, rng.Intn(40))
	case 7:
		return fmt.Sprintf(`{"\u0061":%d}`, i)
	case 8:
		return fmt.Sprintf(`{"long":"%s"}`, strings.Repeat("wide ", 3000)) // out of line
	}
	return event()
}

func shapeTable(tb testing.TB, rows int, value func(i int) string) *durable.Snapshot {
	table := createShape(tb, cw.Shapes[0], 0)
	for at := 0; at < rows; at += 100 {
		if err := table.Update(func(batch *durable.WriteBatch) error {
			for i := at; i < min(at+100, rows); i++ {
				j := value(i)
				if j != "" {
					j = `,"j":` + j
				}
				if err := batch.Put(fmt.Appendf(nil, "k-%09d", i), fmt.Appendf(nil, `{"id":"k-%09d"%s}`, i, j)); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			tb.Fatal(err)
		}
	}
	snapshot, err := table.Snapshot()
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { snapshot.Close() })
	return snapshot
}

// TestStreamColumnsShapes compares documents sent by shape with the ones the
// cell path reads, byte for byte.
func TestStreamColumnsShapes(t *testing.T) {
	for kinds := 1; kinds <= 9; kinds++ {
		rng := rand.New(rand.NewSource(int64(kinds)))
		const rows = 2500
		snapshot := shapeTable(t, rows, func(i int) string {
			if kinds > 1 && rng.Intn(11) == 0 {
				return "" // no value
			}
			return shapeValue(rng, i, kinds)
		})
		for _, sql := range []string{"SELECT j FROM docs", "SELECT id, j, j FROM docs", "SELECT j, id FROM docs", "SELECT j FROM docs LIMIT 40"} {
			if served, _, _ := streamLike(t, sql, query.FromFile(snapshot)); !served {
				t.Fatalf("%s took the cell path", sql)
			}
		}
		for range 10 {
			lo := rng.Intn(rows)
			span := keySpan(lo, lo+1+rng.Intn(300), "/id", "/id")
			streamLike(t, "SELECT j FROM docs WHERE id >= 'a' ORDER BY id", query.FromFileRange(snapshot, &span))
		}
	}
}

// TestShapesReply holds documents of one shape to a fraction of their text,
// their stream to a size limit that counts the text, and both to no garbage.
func TestShapesReply(t *testing.T) {
	const rows = 4000
	rng := rand.New(rand.NewSource(3))
	text := 0
	snapshot := shapeTable(t, rows, func(i int) string {
		v := fmt.Sprintf(`{"status":"%s","country":"%s","plan":"%s","level":%d,"active":%v}`,
			[]string{"open", "closed", "pending"}[rng.Intn(3)], []string{"PT", "US", "DE", "FR"}[rng.Intn(4)],
			[]string{"free", "pro", "enterprise"}[rng.Intn(3)], rng.Intn(5), rng.Intn(2) == 0)
		text += len(v)
		return v
	})
	statement, err := query.PrepareStatement("SELECT j FROM docs")
	if err != nil {
		t.Fatal(err)
	}
	var exec query.Exec
	defer exec.Release()
	w := NewStreamWriter(1, StreamOptions{})
	var wire []byte
	run := func() {
		w.Reset(1, wire[:0])
		if ok, err := statement.StreamColumns(&exec, query.FromFile(snapshot), nil, w); !ok || err != nil {
			t.Fatal(ok, err)
		}
		wire = w.Finish()
	}
	run()
	if len(wire) > text/8 {
		t.Errorf("%d bytes for %d of text", len(wire), text)
	}
	run()
	if n := testing.AllocsPerRun(10, run); n > 0 {
		t.Errorf("%v allocations per reply", n)
	}
	w.SetMaxBytes(text)
	w.Reset(1, wire[:0])
	if _, err := statement.StreamColumns(&exec, query.FromFile(snapshot), nil, w); err != ErrStreamBytes {
		t.Errorf("a result of %d bytes passed a limit of as many: %v", text, err)
	}
}
