package query

import (
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/internal/nodemem"
	"github.com/thesyncim/vibedb/store"
)

// BenchmarkNodeMemoryCharge measures one warm Segment statement with no node
// reservation (the embedded-library path) and with an active one that is
// begun and released per statement, as a session does.
func BenchmarkNodeMemoryCharge(b *testing.B) {
	var segment store.Segment
	for row := range 10000 {
		if _, err := segment.Append(fmt.Appendf(nil, `{"n":%d,"s":"value-%d","g":%d}`, row, row, row%16)); err != nil {
			b.Fatal(err)
		}
	}
	shapes := map[string]*Query{
		"project": Select(Path("n"), Path("s")),
		"group":   Select(Path("g"), Count()).GroupBy("g"),
	}
	for _, name := range []string{"project", "group"} {
		q := shapes[name]
		b.Run(name+"/uncharged", func(b *testing.B) {
			exec := Exec{}
			src := FromSegment(&segment)
			if err := q.RunInto(&exec, src); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if err := q.RunInto(&exec, src); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(name+"/charged", func(b *testing.B) {
			ledger := nodemem.NewLedger(nodemem.PlanFor(1 << 30))
			var reservation nodemem.Reservation
			exec := Exec{Options: ExecOptions{Memory: &reservation}}
			src := FromSegment(&segment)
			reservation.Begin(ledger)
			if err := q.RunInto(&exec, src); err != nil {
				b.Fatal(err)
			}
			reservation.Release()
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				reservation.Begin(ledger)
				if err := q.RunInto(&exec, src); err != nil {
					b.Fatal(err)
				}
				reservation.Release()
			}
			if ledger.Query.Used() != 0 {
				b.Fatalf("leaked %d", ledger.Query.Used())
			}
		})
	}
}
