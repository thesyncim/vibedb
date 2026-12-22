package shardservice

import (
	"math"
	"math/rand"
	"strconv"
	"testing"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/colwire/colwiretest"
	"github.com/thesyncim/vibedb/query"
)

// A reply of whole documents, stored rows to encoded bytes, costs the shard no
// more than a row format: building the result's cells is the least one pays
// before it writes a byte. Documents that storage keeps whole leave nothing to
// spend on making them smaller; coding them costs 1.5 to 2.2 times the cells.
func TestWholeDocumentReplyCost(t *testing.T) {
	if testing.Short() || raceDetectorEnabled {
		t.Skip("measures CPU time")
	}
	const rows = 4096
	for _, corpus := range colwiretest.Corpora(rows) {
		switch corpus.Name {
		case "logs", "numbers", "api", "wide":
		default:
			continue
		}
		shape := colwiretest.Shape{Name: corpus.Name, Cols: 2, Gen: func(_ *rand.Rand, i int) []string {
			return []string{strconv.Itoa(i), corpus.Docs[i%len(corpus.Docs)]}
		}}
		snapshot := wireSnapshot(t, insertWireShape(t, shape, rows))
		statement, err := query.PrepareStatement(wireShapeSQL(shape))
		if err != nil {
			t.Fatal(err)
		}
		source := query.FromFile(snapshot)
		exec := query.Exec{Options: query.ExecOptions{Workers: 1}}
		stream := colwire.NewStreamWriter(shape.Cols, colwire.StreamOptions{})
		var frame []byte
		cells := func() {
			if _, err := statement.RunInto(&exec, source, nil); err != nil {
				t.Fatal(err)
			}
		}
		reply := func() {
			stream.Reset(shape.Cols, frame[:0])
			if served, err := statement.StreamColumns(&exec, source, nil, stream); err != nil || !served {
				t.Fatal(served, err)
			}
			frame = stream.Finish()
		}
		// The least of alternating passes: other work only ever adds.
		least := func(best float64, run func()) float64 {
			start := processCPU()
			for range 4 {
				run()
			}
			return min(best, float64(processCPU()-start)/(4*rows))
		}
		base, cost := math.Inf(1), math.Inf(1)
		for range 12 {
			base, cost = least(base, cells), least(cost, reply)
		}
		exec.Release()
		t.Logf("%s: %.0f ns/row, cells alone %.0f, %.1f B/row", corpus.Name, cost, base, float64(len(frame))/rows)
		if cost > base*5/4 {
			t.Errorf("%s: the reply takes %.0f ns/row, building its cells %.0f", corpus.Name, cost, base)
		}
	}
}
