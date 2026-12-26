package fastconv

import (
	"encoding/binary"
	"math"
	"testing"
)

func BenchmarkFastConv(b *testing.B) {
	var buf [32]byte
	uRaw := []byte("1234567890123456")
	fRaw := []byte("-12345678.8765432")
	w := binary.LittleEndian.Uint64([]byte("01234567"))
	w4 := binary.LittleEndian.Uint32([]byte("2026"))

	b.Run("AppendUint64", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_ = AppendUint64(buf[:0], math.MaxUint64)
		}
	})
	b.Run("AppendInt64", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_ = AppendInt64(buf[:0], math.MinInt64)
		}
	})
	b.Run("ParseUint64Fast_16d", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, ok := ParseUint64Fast(uRaw); !ok {
				b.Fatal("bad")
			}
		}
	})
	b.Run("ParseFloat64Fast", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, ok := ParseFloat64Fast(fRaw); !ok {
				b.Fatal("bad")
			}
		}
	})
	b.Run("SWARParse8DigitsLE", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, ok := SWARParse8DigitsLE(w); !ok {
				b.Fatal("bad")
			}
		}
	})
	b.Run("SWARParse4DigitsLE", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, ok := SWARParse4DigitsLE(w4); !ok {
				b.Fatal("bad")
			}
		}
	})
	b.Run("FastDaysFromCivil", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_ = FastDaysFromCivil(2026, 12, 26)
		}
	})
}
