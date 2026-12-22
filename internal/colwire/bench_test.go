package colwire

import (
	"syscall"
	"testing"
	"time"

	cw "github.com/thesyncim/vibedb/internal/colwire/colwiretest"
	"github.com/thesyncim/vibedb/query"
)

// Run with -benchtime=200x or similar fixed counts on a loaded machine. Each
// op is one 4096-row batch; ns/row and B/row are reported per row.

const benchRows = 4096

// cpuNow is the process's user+system CPU time. On a loaded machine wall
// time measures the scheduler; CPU time measures the work.
func cpuNow() time.Duration {
	var ru syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &ru)
	return time.Duration(ru.Utime.Nano() + ru.Stime.Nano())
}

var cpuStart time.Duration

func startTimer(b *testing.B) {
	b.ReportAllocs()
	b.ResetTimer()
	cpuStart = cpuNow()
}

func reportRows(b *testing.B, bytes int) {
	cpu := cpuNow() - cpuStart
	b.ReportMetric(float64(cpu.Nanoseconds())/float64(b.N*benchRows), "cpu-ns/row")
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*benchRows), "ns/row")
	b.ReportMetric(float64(bytes)/benchRows, "B/row")
}

func BenchmarkEncode(b *testing.B) {
	for _, s := range cw.Shapes {
		rows := cw.Rows(s, benchRows, 5)
		b.Run(s.Name+"/json", func(b *testing.B) {
			buf := make([]byte, 0, 4<<20)
			startTimer(b)
			for range b.N {
				buf = cw.AppendJSONRows(buf[:0], rows)
			}
			reportRows(b, len(buf))
		})
		for _, mode := range []struct {
			name string
			opts Options
		}{{"columnar", Options{}}, {"columnar+lz4", Options{LZ4: true}}} {
			b.Run(s.Name+"/"+mode.name, func(b *testing.B) {
				enc := NewEncoder(s.Cols, mode.opts)
				buf := make([]byte, 0, 4<<20)
				columns := make([][]query.Cell, s.Cols)
				for _, row := range rows {
					for c, cell := range row {
						columns[c] = append(columns[c], cell)
					}
				}
				encode := func() {
					for c, cells := range columns {
						enc.AppendColumn(c, cells)
					}
					enc.EndRows(len(rows))
					buf = enc.AppendBatch(buf[:0])
				}
				encode()
				encode()
				startTimer(b)
				for range b.N {
					encode()
				}
				reportRows(b, len(buf))
			})
		}
	}
}

func BenchmarkDecode(b *testing.B) {
	for _, s := range cw.Shapes {
		rows := cw.Rows(s, benchRows, 5)
		b.Run(s.Name+"/json", func(b *testing.B) {
			src := cw.AppendJSONRows(nil, rows)
			cols := make([][]query.Cell, s.Cols)
			for i := range cols {
				cols[i] = make([]query.Cell, benchRows)
			}
			var scratch []byte
			startTimer(b)
			for range b.N {
				if err := cw.DecodeJSONRows(src, cols, &scratch); err != nil {
					b.Fatal(err)
				}
			}
			reportRows(b, len(src))
		})
		for _, mode := range []struct {
			name string
			opts Options
		}{{"columnar", Options{}}, {"columnar+lz4", Options{LZ4: true}}} {
			b.Run(s.Name+"/"+mode.name, func(b *testing.B) {
				enc := NewEncoder(s.Cols, mode.opts)
				for _, row := range rows {
					for c, cell := range row {
						enc.AppendCell(c, cell)
					}
					enc.EndRow()
				}
				src := enc.AppendBatch(nil)
				var dec Decoder
				if _, err := dec.Decode(src); err != nil {
					b.Fatal(err)
				}
				startTimer(b)
				for range b.N {
					if _, err := dec.Decode(src); err != nil {
						b.Fatal(err)
					}
					for c := 0; c < s.Cols; c++ {
						if _, err := dec.Column(c); err != nil {
							b.Fatal(err)
						}
					}
				}
				reportRows(b, len(src))
			})
		}
	}
}
