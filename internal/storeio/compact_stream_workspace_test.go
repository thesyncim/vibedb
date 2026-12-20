package storeio

import (
	"bytes"
	"testing"
)

func streamWorkspaceValues(value string, n int) [][]byte {
	values := make([][]byte, n)
	for i := range values {
		values[i] = []byte(value)
	}
	return values
}

func TestStreamWorkspaceEncoding(t *testing.T) {
	var got, ref compactStreamScratch
	for _, value := range []string{"", "0", "null", "false", `"Ada"`, "-12345", "1234567", "123456789012345", `"2025-01-01"`, "\x00\xff"} {
		for _, n := range []int{1, 2, 63, 64, 65, 512} {
			values := streamWorkspaceValues(value, n)
			for _, changed := range []bool{false, true} {
				if changed {
					values[n-1] = []byte("9")
				}
				a := got.encode(values)
				b := encodeCompactShapeBeforeAlphabetUnionReuse(&ref, values, nil, 0, nil, nil)
				assertCompactEncodingEqual(t, a, b)
				x, err := a.appendBinary(nil)
				if err != nil {
					t.Fatal(err)
				}
				y, err := b.appendBinary(nil)
				if err != nil || !bytes.Equal(x, y) {
					t.Fatalf("value %q rows %d changed %v %v", value, n, changed, err)
				}
			}
		}
	}
}

func BenchmarkStreamWorkspace(b *testing.B) {
	benchmarkStreamWorkspace(b, false)
}
func BenchmarkStreamCold(b *testing.B) { benchmarkStreamWorkspace(b, true) }
func benchmarkStreamWorkspace(b *testing.B, cold bool) {
	for _, name := range []string{"constant", "mixed", "distinct"} {
		values := streamWorkspaceValues(`"Ada"`, 512)
		if name == "mixed" {
			for i := range values {
				values[i][1] += byte(i % 8)
			}
		}
		if name == "distinct" {
			for i := range values {
				values[i] = []byte{byte(i >> 8), byte(i), 0, 1, 2, 3, 4, 5}
			}
		}
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			if cold {
				for b.Loop() {
					var sc compactStreamScratch
					if sc.encode(values).count != len(values) {
						b.Fatal()
					}
				}
				return
			}
			var sc compactStreamScratch
			sc.encode(values)
			b.ReportAllocs()
			for b.Loop() {
				if sc.encode(values).count != len(values) {
					b.Fatal()
				}
			}
		})
	}
}

func TestStreamWorkspaceDictionaryOrder(t *testing.T) {
	var sc compactStreamScratch
	for _, distinct := range []int{2, 15, 16, 17, 127, 256, 512, 3} {
		values := make([][]byte, 0, 2*distinct)
		for i := distinct - 1; i >= 0; i-- {
			values = append(values, []byte{byte(i >> 8), byte(i)}, []byte{byte((distinct - 1) >> 8), byte(distinct - 1)})
		}
		sc.measureDictionary(values)
		enc := sc.finishDictionary(values)
		if len(enc.dict) != distinct {
			t.Fatal(len(enc.dict), distinct)
		}
		for i, v := range enc.dict {
			if len(v) != 2 || int(v[0])*256+int(v[1]) != i {
				t.Fatalf("entry %d got %x", i, v)
			}
		}
		compactCodecRoundTrip(t, enc, values)
	}
}

func TestConstantStreamNoWorkspace(t *testing.T) {
	values := streamWorkspaceValues("null", 4096)
	if n := testing.AllocsPerRun(25, func() {
		var sc compactStreamScratch
		enc := sc.encode(values)
		if enc.kind != compactStreamDictionary || enc.width != 0 || len(enc.dict) != 1 || len(enc.data) != 0 || enc.count != len(values) {
			t.Fatal(enc)
		}
	}); n != 0 {
		t.Fatal(n)
	}
}
