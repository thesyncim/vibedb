package colwire

import (
	"testing"

	cw "github.com/thesyncim/vibedb/internal/colwire/colwiretest"
	"github.com/thesyncim/vibedb/query"
)

// Benchmarks over 1024-document batches of one JSON column. ns/doc is process
// CPU time, which a loaded machine distorts less than wall time.

const shredRows = 1024

type shredBench struct {
	cw.Corpus
	rows  [][]query.Cell
	text  int
	batch []byte
	lz4   []byte
}

func shredBenches(b *testing.B) []shredBench {
	var out []shredBench
	for _, c := range cw.Corpora(shredRows) {
		s := shredBench{Corpus: c}
		for _, d := range c.Docs {
			s.rows = append(s.rows, []query.Cell{query.JSONValueCell([]byte(d))})
			s.text += len(d)
		}
		for _, lz := range []bool{false, true} {
			enc := NewEncoder(1, Options{Shred: true, LZ4: lz})
			encodeDocs(enc, c.Docs)
			if w := enc.AppendBatch(nil); lz {
				s.lz4 = w
			} else {
				s.batch = w
			}
		}
		out = append(out, s)
	}
	return out
}

func perDoc(b *testing.B, bytes int) {
	cpu := float64((cpuNow() - cpuStart).Nanoseconds()) / float64(b.N*shredRows)
	b.ReportMetric(cpu, "cpu-ns/doc")
	if bytes != 0 {
		b.ReportMetric(float64(bytes)/shredRows/cpu*1e3, "MB/s-text")
	}
}

func BenchmarkShredEncode(b *testing.B) {
	for _, s := range shredBenches(b) {
		var buf []byte
		b.Run(s.Name+"/json-append", func(b *testing.B) {
			startTimer(b)
			for range b.N {
				buf = cw.AppendJSONRows(buf[:0], s.rows)
			}
			perDoc(b, s.text)
		})
		b.Run(s.Name+"/text", func(b *testing.B) {
			enc := NewEncoder(1, Options{})
			startTimer(b)
			for range b.N {
				for _, row := range s.rows {
					enc.AppendCell(0, row[0])
					enc.EndRow()
				}
				buf = enc.AppendBatch(buf[:0])
			}
			perDoc(b, s.text)
		})
		for _, lz := range []bool{false, true} {
			name := "/shred"
			if lz {
				name += "+lz4"
			}
			b.Run(s.Name+name, func(b *testing.B) {
				enc := NewEncoder(1, Options{Shred: true, LZ4: lz})
				startTimer(b)
				for range b.N {
					for _, row := range s.rows {
						enc.AppendCell(0, row[0])
						enc.EndRow()
					}
					buf = enc.AppendBatch(buf[:0])
				}
				perDoc(b, s.text)
			})
		}
	}
}

func BenchmarkShredDecode(b *testing.B) {
	for _, s := range shredBenches(b) {
		b.Run(s.Name+"/json-rows", func(b *testing.B) {
			src := cw.AppendJSONRows(nil, s.rows)
			cols := [][]query.Cell{make([]query.Cell, shredRows)}
			var scratch []byte
			startTimer(b)
			for range b.N {
				if err := cw.DecodeJSONRows(src, cols, &scratch); err != nil {
					b.Fatal(err)
				}
			}
			perDoc(b, s.text)
		})
		for _, m := range []struct {
			name  string
			src   []byte
			cells bool
		}{{"/views", s.batch, false}, {"/views+lz4", s.lz4, false}, {"/text", s.batch, true}} {
			b.Run(s.Name+m.name, func(b *testing.B) {
				var dec Decoder
				startTimer(b)
				for range b.N {
					if _, err := dec.Decode(m.src); err != nil {
						b.Fatal(err)
					}
					if m.cells {
						if _, err := dec.Column(0); err != nil {
							b.Fatal(err)
						}
					}
				}
				perDoc(b, s.text)
			})
		}
	}
}

// BenchmarkShredFilter is WHERE doc #>> path = $1 on a decoded batch, beside
// the same values as a top level column and as a Go slice of integers.
func BenchmarkShredFilter(b *testing.B) {
	for _, s := range shredBenches(b) {
		var dec, native Decoder
		if _, err := dec.Decode(s.batch); err != nil {
			b.Fatal(err)
		}
		l, ok := locate(&dec, s.Path)
		if !ok || len(l.Rows) != shredRows {
			b.Fatalf("%s: path not on every row", s.Name)
		}
		enc := NewEncoder(1, Options{Shred: true})
		l.View.rewind()
		var texts [][]byte
		for range l.View.rows {
			texts = append(texts, l.View.appendNext(nil, maxInt))
		}
		var want []byte
		for i, at := range l.At {
			enc.AppendSpelling(0, texts[at])
			enc.EndRow()
			if i == 3 {
				want = texts[at]
			}
		}
		if want[0] == '"' {
			want = want[1 : len(want)-1]
		}
		if _, err := native.Decode(enc.AppendBatch(nil)); err != nil {
			b.Fatal(err)
		}
		sel := make([]int32, 0, shredRows)
		b.Run(s.Name+"/path+filter", func(b *testing.B) {
			var l Located
			startTimer(b)
			for range b.N {
				dec.Locate(0, &l)
				for _, p := range s.Path {
					if n, ok := parseInt([]byte(p)); ok {
						l.Index(int(n))
					} else {
						l.Field([]byte(p))
					}
				}
				sel, _ = l.SelectTextEqual(sel[:0], want)
			}
			perDoc(b, 0)
		})
		b.Run(s.Name+"/native-column", func(b *testing.B) {
			var l Located
			startTimer(b)
			for range b.N {
				native.Locate(0, &l)
				sel, _ = l.SelectTextEqual(sel[:0], want)
			}
			perDoc(b, 0)
		})
	}
}
