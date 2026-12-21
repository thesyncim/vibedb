package colwire

import (
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"strconv"
	"testing"

	"github.com/thesyncim/vibedb/query"
)

const benchRows = 4096

type dataset struct {
	name  string
	cols  int
	cells []query.Cell // row-major
}

// buildDataset renders each row as JSON text and parses every cell with
// query.ParseJSONCell, so cells look exactly like engine output.
func buildDataset(name string, cols int, row func(r *rand.Rand, i int, out []string)) dataset {
	r := rand.New(rand.NewPCG(42, uint64(len(name))))
	d := dataset{name: name, cols: cols, cells: make([]query.Cell, 0, benchRows*cols)}
	out := make([]string, cols)
	for i := 0; i < benchRows; i++ {
		row(r, i, out)
		for _, s := range out {
			c, err := query.ParseJSONCell([]byte(s))
			if err != nil {
				panic(fmt.Sprintf("%s: %q: %v", name, s, err))
			}
			d.cells = append(d.cells, c)
		}
	}
	return d
}

func benchText(r *rand.Rand, lo, hi int) string {
	const vocab = "the quick brown fox jumps over lazy dog order shipping delayed customer asked for gift wrap please call before delivery fragile"
	n := lo + r.IntN(hi-lo)
	b := make([]byte, 0, n+8)
	for len(b) < n {
		start := r.IntN(len(vocab) - 8)
		b = append(b, vocab[start:start+1+r.IntN(7)]...)
	}
	return string(b[:n])
}

func benchTS(i int, r *rand.Rand) string {
	sec := 1704067200 + i*37 + r.IntN(30)
	day := sec / 86400
	return fmt.Sprintf("2024-%02d-%02dT%02d:%02d:%02dZ", 1+day/28%12, 1+day%28, sec/3600%24, sec/60%60, sec%60)
}

var statuses = []string{"pending", "paid", "shipped", "delivered", "cancelled"}

func benchDatasets() []dataset {
	q := strconv.Quote
	return []dataset{
		buildDataset("ids_ints", 3, func(r *rand.Rand, i int, o []string) {
			o[0] = strconv.Itoa(1_000_000 + i)
			o[1] = strconv.Itoa(r.IntN(100))
			if r.IntN(5) == 0 {
				o[2] = "null"
			} else {
				o[2] = strconv.Itoa(r.IntN(1_000_000))
			}
		}),
		buildDataset("orders", 6, func(r *rand.Rand, i int, o []string) {
			o[0] = strconv.Itoa(5_000_000 + i)
			o[1] = strconv.Itoa(100_000 + r.IntN(500)*37)
			o[2] = q(statuses[r.IntN(len(statuses))])
			o[3] = strconv.FormatFloat(float64(100+r.IntN(99900))/100, 'f', -1, 64)
			o[4] = q(benchTS(i, r))
			if r.IntN(5) == 0 {
				o[5] = "null"
			} else {
				o[5] = q(benchText(r, 20, 60))
			}
		}),
		buildDataset("docs", 2, func(r *rand.Rand, i int, o []string) {
			o[0] = strconv.Itoa(i + 1)
			o[1] = fmt.Sprintf(`{"user":%d,"name":%q,"active":%t,"score":%d,"tags":[%q,%q],"city":%q}`,
				r.IntN(100000), benchText(r, 6, 14), r.IntN(2) == 0, r.IntN(1000),
				statuses[r.IntN(5)], statuses[r.IntN(5)], []string{"Lisbon", "Porto", "Berlin", "Paris"}[r.IntN(4)])
		}),
		buildDataset("wide_mixed", 12, func(r *rand.Rand, i int, o []string) {
			o[0] = strconv.Itoa(i)
			o[1] = strconv.FormatBool(r.IntN(3) == 0)
			o[2] = strconv.FormatFloat(r.NormFloat64()*1000, 'g', -1, 64)
			o[3] = q(statuses[r.IntN(5)])
			o[4] = q(benchText(r, 5, 30))
			o[5] = fmt.Sprintf(`{"k":%d,"v":%q}`, r.IntN(50), statuses[r.IntN(5)])
			o[6] = []string{"1.50", "2.00", "10.25"}[r.IntN(3)]
			o[7] = []string{"1", "2.5", `"x"`, "true", "null"}[r.IntN(5)]
			if r.IntN(10) == 0 {
				o[8] = "null"
			} else {
				o[8] = strconv.Itoa(r.IntN(1 << 20))
			}
			o[9] = q(benchTS(i, r))
			o[10] = "null"
			o[11] = q("constant-tenant")
		}),
	}
}

// jsonEncode is the current wire: row-major u8 null + u32 BE length + JSON.
func jsonEncode(dst []byte, cells []query.Cell) []byte {
	for i := range cells {
		c := cells[i]
		if c.IsNull() {
			dst = append(dst, 1)
			continue
		}
		dst = append(dst, 0, 0, 0, 0, 0)
		at := len(dst)
		dst = c.AppendJSON(dst)
		binary.BigEndian.PutUint32(dst[at-4:], uint32(len(dst)-at))
	}
	return dst
}

// jsonDecode is the current gateway path: walk the frame and ParseJSONCell
// every non-null cell into a row-major slice.
func jsonDecode(buf []byte, dst []query.Cell, scratch *[]byte) ([]query.Cell, error) {
	dst = dst[:0]
	*scratch = (*scratch)[:0]
	for len(buf) > 0 {
		if buf[0] == 1 {
			dst = append(dst, query.NullCell())
			buf = buf[1:]
			continue
		}
		n := int(binary.BigEndian.Uint32(buf[1:]))
		c, err := query.ParseJSONCellInto(buf[5:5+n], scratch)
		if err != nil {
			return nil, err
		}
		dst = append(dst, c)
		buf = buf[5+n:]
	}
	return dst, nil
}

func reportPerRow(b *testing.B, bytes int) {
	b.ReportMetric(float64(bytes)/benchRows, "B/row")
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/benchRows, "ns/row")
}

func BenchmarkWire(b *testing.B) {
	for _, d := range benchDatasets() {
		b.Run(d.name+"/json/encode", func(b *testing.B) {
			buf := jsonEncode(nil, d.cells)
			b.ReportAllocs()
			for b.Loop() {
				buf = jsonEncode(buf[:0], d.cells)
			}
			reportPerRow(b, len(buf))
		})
		b.Run(d.name+"/json/decode", func(b *testing.B) {
			buf := jsonEncode(nil, d.cells)
			var dst []query.Cell
			var scratch []byte
			dst, _ = jsonDecode(buf, dst, &scratch)
			b.ReportAllocs()
			for b.Loop() {
				dst, _ = jsonDecode(buf, dst, &scratch)
			}
			reportPerRow(b, len(buf))
		})
		for _, mode := range []struct {
			name   string
			opts   Options
			borrow bool
		}{
			{"colwire", Options{Compression: CompressNone}, false},
			{"colwire_borrow", Options{Compression: CompressNone}, true},
			{"colwire_lz4", Options{CompressThreshold: 1, MinCompressSavingPct: 1}, false},
		} {
			var bld Builder
			bld.SetBorrow(mode.borrow)
			encode := func(dst []byte) []byte {
				bld.Reset(d.cols)
				for r := 0; r < benchRows; r++ {
					bld.AppendRow(d.cells[r*d.cols : (r+1)*d.cols])
				}
				out, err := bld.AppendBatch(dst, mode.opts)
				if err != nil {
					b.Fatal(err)
				}
				return out
			}
			b.Run(d.name+"/"+mode.name+"/encode", func(b *testing.B) {
				buf := encode(nil)
				b.ReportAllocs()
				for b.Loop() {
					buf = encode(buf[:0])
				}
				reportPerRow(b, len(buf))
			})
			b.Run(d.name+"/"+mode.name+"/decode", func(b *testing.B) {
				buf := encode(nil)
				var ws Workspace
				var dst []query.Cell
				b.ReportAllocs()
				for b.Loop() {
					bt, err := ParseBatch(buf, &ws)
					if err != nil {
						b.Fatal(err)
					}
					dst = bt.DecodeRowMajor(dst)
				}
				reportPerRow(b, len(buf))
			})
		}
	}
}

// BenchmarkStringOffsets compares bitpacked lengths (the default) with u32
// offsets for the orders note column and the docs JSON column.
func BenchmarkStringOffsets(b *testing.B) {
	for _, d := range benchDatasets()[1:3] {
		for _, f := range []struct {
			name string
			enc  uint8
		}{{"lenpacked", encPlain}, {"off32", encOff32}} {
			b.Run(d.name+"/"+f.name, func(b *testing.B) {
				var bld Builder
				bld.Reset(d.cols)
				for r := 0; r < benchRows; r++ {
					bld.AppendRow(d.cells[r*d.cols : (r+1)*d.cols])
				}
				buf, _ := bld.AppendBatch(nil, Options{Compression: CompressNone, forceBytesEnc: f.enc})
				var ws Workspace
				var dst []query.Cell
				for b.Loop() {
					bt, _ := ParseBatch(buf, &ws)
					dst = bt.DecodeRowMajor(dst)
				}
				reportPerRow(b, len(buf))
			})
		}
	}
}
