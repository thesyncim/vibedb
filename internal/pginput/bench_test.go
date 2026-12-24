package pginput

import (
	"strings"
	"testing"
	"time"
)

var benchNow = time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)

func BenchmarkPGInputUUID(b *testing.B) {
	const s = "550e8400-e29b-41d4-a716-446655440000"
	var u [16]byte
	b.ReportAllocs()
	for b.Loop() {
		if !UUID(s, &u) {
			b.Fatal("bad uuid")
		}
	}
}

func BenchmarkPGInputAppendUUID(b *testing.B) {
	u := [16]byte{0x55, 0x0e, 0x84, 0x00, 0xe2, 0x9b, 0x41, 0xd4, 0xa7, 0x16, 0x44, 0x66, 0x55, 0x44, 0x00, 0x00}
	dst := make([]byte, 0, 64)
	b.ReportAllocs()
	for b.Loop() {
		dst = AppendUUID(dst[:0], &u)
	}
}

func BenchmarkPGInputInteger(b *testing.B) {
	const s = "1234567890123456"
	b.ReportAllocs()
	for b.Loop() {
		if _, err := Integer(s, 64, nil); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkPGInputParseTimestampISO(b *testing.B) {
	const s = "2026-12-22 10:20:30.123456+00:00"
	b.ReportAllocs()
	for b.Loop() {
		if _, _, err := ParseTimestamp(s, true, benchNow); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkPGInputParseDateISO(b *testing.B) {
	const s = "2026-12-22"
	b.ReportAllocs()
	for b.Loop() {
		if _, err := ParseDate(s, benchNow); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkPGInputNumeric(b *testing.B) {
	const s = "1234567890.123456"
	b.ReportAllocs()
	for b.Loop() {
		if ok, err := Numeric(s, 18, 6, nil); !ok || err != nil {
			b.Fatal(ok, err)
		}
	}
}

func BenchmarkPGInputByteaHex2KiB(b *testing.B) {
	s := `\x` + strings.Repeat("deadbeefcafebabe", 128)
	b.SetBytes(int64(len(s)))
	b.ReportAllocs()
	for b.Loop() {
		if ok, err := Bytea(s, nil); !ok || err != nil {
			b.Fatal(ok, err)
		}
	}
}

func BenchmarkPGInputByteaEscape2KiB(b *testing.B) {
	s := strings.Repeat("plain-ascii-bytes-for-bytea-escape-fast-path-", 46)
	b.SetBytes(int64(len(s)))
	b.ReportAllocs()
	for b.Loop() {
		if ok, err := Bytea(s, nil); !ok || err != nil {
			b.Fatal(ok, err)
		}
	}
}

func BenchmarkPGInputBitString2KiB(b *testing.B) {
	s := "b" + strings.Repeat("01101001", 256)
	b.SetBytes(int64(len(s)))
	b.ReportAllocs()
	for b.Loop() {
		if ok, err := BitString(s, 0, true, nil); !ok || err != nil {
			b.Fatal(ok, err)
		}
	}
}

func BenchmarkPGInputJSONBScalars2KiB(b *testing.B) {
	s := `{"doc":"` + strings.Repeat("The quick brown fox jumps over the lazy dog. ", 40) + `","count":12345,"ok":true,"tags":["alpha","beta","gamma"]}`
	b.SetBytes(int64(len(s)))
	b.ReportAllocs()
	for b.Loop() {
		if ok, err := JSONBScalars(s, nil); !ok || err != nil {
			b.Fatal(ok, err)
		}
	}
}
