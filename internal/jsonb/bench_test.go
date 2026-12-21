package jsonb

import (
	"strings"
	"testing"

	"github.com/thesyncim/vibejson"
)

const benchDocs = 1024

type benchSet struct {
	benchCorpus
	text    [][]byte
	bin     []Value
	pathB   [][]byte
	pointer string
	textB   int
	binB    int
}

func loadBenchSets(b *testing.B) []benchSet {
	var sets []benchSet
	for _, c := range benchCorpora(benchDocs) {
		s := benchSet{benchCorpus: c, pointer: "/" + strings.Join(c.path, "/")}
		for _, p := range c.path {
			s.pathB = append(s.pathB, []byte(p))
		}
		for _, d := range c.docs {
			v, err := Encode(nil, []byte(d))
			if err != nil {
				b.Fatal(err)
			}
			s.text = append(s.text, []byte(d))
			s.bin = append(s.bin, v)
			s.textB += len(d)
			s.binB += len(v)
		}
		sets = append(sets, s)
	}
	return sets
}

func BenchmarkEncode(b *testing.B) {
	for _, s := range loadBenchSets(b) {
		b.Run(s.name, func(b *testing.B) {
			var e Encoder
			dst := make([]byte, 0, 1<<16)
			b.SetBytes(int64(s.textB / len(s.text)))
			b.ReportAllocs()
			for i := 0; b.Loop(); i++ {
				dst, _ = e.Encode(dst[:0], s.text[i%len(s.text)])
			}
			b.ReportMetric(float64(s.textB)/float64(len(s.text)), "text-B/doc")
			b.ReportMetric(float64(s.binB)/float64(len(s.bin)), "bin-B/doc")
			b.ReportMetric(float64(keyedVectorBytes(b, s.bin))/float64(len(s.bin)), "keyed-B/doc")
		})
	}
}

// BenchmarkValidateText is the vibejson SIMD-class validator over the same
// text: the floor any text parser pays before it builds anything.
func BenchmarkValidateText(b *testing.B) {
	for _, s := range loadBenchSets(b) {
		b.Run(s.name, func(b *testing.B) {
			b.SetBytes(int64(s.textB / len(s.text)))
			b.ReportAllocs()
			for i := 0; b.Loop(); i++ {
				if !vibejson.Valid(s.text[i%len(s.text)]) {
					b.Fatal("invalid")
				}
			}
		})
	}
}

func BenchmarkValidateBinary(b *testing.B) {
	for _, s := range loadBenchSets(b) {
		b.Run(s.name, func(b *testing.B) {
			b.SetBytes(int64(s.binB / len(s.bin)))
			b.ReportAllocs()
			for i := 0; b.Loop(); i++ {
				if Validate(s.bin[i%len(s.bin)]) != nil {
					b.Fatal("invalid")
				}
			}
		})
	}
}

// BenchmarkPathText is #>> on JSON text with vibejson's trusted pointer
// scan, which is how a path is read from a stored document today.
func BenchmarkPathText(b *testing.B) {
	for _, s := range loadBenchSets(b) {
		b.Run(s.name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; b.Loop(); i++ {
				_, ok, err := vibejson.ScanFirstRawTrusted(s.text[i%len(s.text)], s.pointer)
				if !ok || err != nil {
					b.Fatal("missing")
				}
			}
		})
	}
}

func BenchmarkPathBinary(b *testing.B) {
	for _, s := range loadBenchSets(b) {
		b.Run(s.name, func(b *testing.B) {
			out := make([]byte, 0, 256)
			b.ReportAllocs()
			for i := 0; b.Loop(); i++ {
				v, ok := s.bin[i%len(s.bin)].Path(s.pathB)
				if !ok {
					b.Fatal("missing")
				}
				out = v.AppendUnquoted(out[:0])
			}
		})
	}
}

func BenchmarkAppendText(b *testing.B) {
	for _, s := range loadBenchSets(b) {
		b.Run(s.name, func(b *testing.B) {
			out := make([]byte, 0, 1<<16)
			b.SetBytes(int64(s.textB / len(s.text)))
			b.ReportAllocs()
			for i := 0; b.Loop(); i++ {
				out = s.bin[i%len(s.bin)].AppendText(out[:0])
			}
		})
	}
}

func BenchmarkContains(b *testing.B) {
	for _, s := range loadBenchSets(b) {
		probe := s.bin[3]
		v, _ := probe.Path(s.pathB)
		// Build {path: value} as the probe, the shape of WHERE doc @> '{...}'.
		text := string(v.AppendText(nil))
		for k := len(s.path) - 1; k >= 0; k-- {
			if _, err := parsePathIndexString(s.path[k]); err {
				text = "[" + text + "]"
			} else {
				text = `{"` + s.path[k] + `":` + text + "}"
			}
		}
		needle, err := Encode(nil, []byte(text))
		if err != nil {
			b.Fatal(err)
		}
		b.Run(s.name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; b.Loop(); i++ {
				_ = Contains(s.bin[i%len(s.bin)], needle)
			}
		})
	}
}

func parsePathIndexString(p string) (int, bool) { return parsePathIndex([]byte(p)) }

// keyedVectorBytes is the size of the vector's values with keys moved to
// one shared dictionary, the dictionary included.
func keyedVectorBytes(tb testing.TB, vals []Value) int {
	var keys [][]byte
	for _, v := range vals {
		keys = CollectKeys(keys, v)
	}
	d := NewDict(keys)
	size := len(d.AppendBinary(nil))
	var buf []byte
	for _, v := range vals {
		var err error
		if buf, err = AppendKeyed(buf[:0], v, d); err != nil {
			tb.Fatal(err)
		}
		size += len(buf)
	}
	return size
}
