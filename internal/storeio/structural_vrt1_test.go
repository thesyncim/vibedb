package storeio

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"testing"
)

func makeSyntheticVRT1Rows(n int, variableTail bool) [][]byte {
	rows := make([][]byte, n)
	for i := range n {
		var tail []byte
		if variableTail {
			switch i % 4 {
			case 0:
				tail = []byte(fmt.Sprintf("item-%06d-us-east-1", i))
			case 1:
				tail = []byte(fmt.Sprintf("item-%06d-eu-central-1-extra-metadata", i))
			case 2:
				tail = []byte(fmt.Sprintf("item-%06d-ap-southeast-1", i))
			default:
				tail = []byte(fmt.Sprintf("item-%06d-us-west-2-payload-text-%d", i, i%7))
			}
		} else {
			tail = []byte(fmt.Sprintf("item-%06d-fixed", i))
		}
		buf := make([]byte, 8+1+24+4+len(tail))
		copy(buf[0:4], "VRT1")
		buf[4] = 1
		buf[5] = 0
		binary.LittleEndian.PutUint16(buf[6:8], 4)
		buf[8] = 0 // null bitmap
		binary.LittleEndian.PutUint64(buf[9:17], uint64(i+1))
		binary.LittleEndian.PutUint64(buf[17:25], uint64((i+1)%200))
		binary.LittleEndian.PutUint64(buf[25:33], uint64((i*37)%10000))
		binary.LittleEndian.PutUint32(buf[33:37], uint32(len(tail)))
		copy(buf[37:], tail)
		rows[i] = buf
	}
	return rows
}

func TestStructuralVRT1RoundTripAndCompression(t *testing.T) {
	for _, tc := range []struct {
		name         string
		rows         int
		variableTail bool
	}{
		{"fixed_256", 256, false},
		{"variable_256", 256, true},
		{"variable_64", 64, true},
		{"small_4", 4, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rows := makeSyntheticVRT1Rows(tc.rows, tc.variableTail)
			rawBytes := 0
			for _, r := range rows {
				rawBytes += len(r)
			}
			var sc compactStreamScratch
			enc, ok := sc.tryEncodeStructuralVRT1(rows, rawBytes)
			if !ok {
				t.Fatalf("expected StructuralVRT1 to compress %s (raw=%d)", tc.name, rawBytes)
			}
			var col StructuralColumn
			if err := openStructuralColumnInto(&col, enc.data, true); err != nil {
				t.Fatalf("openStructuralColumnInto: %v", err)
			}
			if col.Kind() != StructuralVRT1 || col.Len() != tc.rows {
				t.Fatalf("got kind=%s rows=%d, want vrt1/%d", col.Kind(), col.Len(), tc.rows)
			}
			var dst []byte
			for i, want := range rows {
				var err error
				dst, err = col.DecodeRow(dst[:0], i)
				if err != nil {
					t.Fatalf("DecodeRow(%d): %v", i, err)
				}
				if !bytes.Equal(dst, want) {
					t.Fatalf("row %d mismatch:\n got=%x\nwant=%x", i, dst, want)
				}
				gotLen, lenOK := col.rowLen(i)
				if !lenOK || gotLen != len(want) {
					t.Fatalf("rowLen(%d) = (%d, %v), want (%d, true)", i, gotLen, lenOK, len(want))
				}
			}
			ratio := float64(rawBytes) / float64(len(enc.data))
			t.Logf("%s: raw=%d compressed=%d (%.2fx smaller)", tc.name, rawBytes, len(enc.data), ratio)
			if tc.rows >= 64 && ratio < 2.0 {
				t.Fatalf("%s compression ratio too low: %.2fx (want >= 2.0x)", tc.name, ratio)
			}
			// Warm random-access decode and rowLen must allocate 0 B/0.
			if a := testing.AllocsPerRun(50, func() {
				var err error
				dst, err = col.DecodeRow(dst[:0], tc.rows/2)
				if err != nil || len(dst) == 0 {
					t.Fatal(err)
				}
				if gotLen, lenOK := col.rowLen(tc.rows / 2); !lenOK || gotLen != len(dst) {
					t.Fatalf("rowLen mismatch: (%d, %v) vs %d", gotLen, lenOK, len(dst))
				}
			}); a != 0 {
				t.Fatalf("DecodeRow warm allocs = %.2f, want 0", a)
			}
		})
	}
}

func TestStructuralVRT1FailClosed(t *testing.T) {
	rows := makeSyntheticVRT1Rows(64, true)
	rawBytes := 0
	for _, r := range rows {
		rawBytes += len(r)
	}
	var sc compactStreamScratch
	enc, ok := sc.tryEncodeStructuralVRT1(rows, rawBytes)
	if !ok {
		t.Fatal("expected encode ok")
	}
	// Truncations at key boundaries must fail closed.
	for _, cut := range []int{0, 1, 7, 8, 10, len(enc.data) / 2, len(enc.data) - 1} {
		var col StructuralColumn
		if err := openStructuralColumnInto(&col, enc.data[:cut], true); err == nil {
			t.Fatalf("expected corrupt error for truncation at %d", cut)
		}
	}
	// Bad flags / unknown plane kind must fail closed.
	bad := append([]byte(nil), enc.data...)
	bad[8] |= 0x80
	var col StructuralColumn
	if err := openStructuralColumnInto(&col, bad, true); err == nil {
		t.Fatal("expected corrupt error for bad flags")
	}
	bad2 := append([]byte(nil), enc.data...)
	bad2[11] = 99
	if err := openStructuralColumnInto(&col, bad2, true); err == nil {
		t.Fatal("expected corrupt error for unknown plane kind")
	}
}
