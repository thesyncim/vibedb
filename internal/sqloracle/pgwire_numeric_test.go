package sqloracle

import (
	"encoding/binary"
	"testing"
)

func TestOraclePGNumeric(t *testing.T) {
	words := func(v ...uint16) []byte {
		var b []byte
		for _, w := range v {
			b = binary.BigEndian.AppendUint16(b, w)
		}
		return b
	}
	for _, tc := range []struct {
		text   string
		binary []byte
		want   string
	}{
		{"0.00", words(0, 0, 0, 2), "Q:0"},
		{"-0.50", words(1, 0xffff, 0x4000, 2, 5000), "Q:-1/2"},
		{"0.00000001", words(1, 0xfffe, 0, 8, 1), "Q:1/100000000"},
		{"12345.25", words(3, 1, 0, 2, 1, 2345, 2500), "Q:49381/4"},
		{"100000000000000000000", words(1, 5, 0, 0, 1), "Q:100000000000000000000"},
	} {
		for mode, data := range [][]byte{[]byte(tc.text), tc.binary} {
			got, err := encodePGWireCell(pgColDesc{typeOID: pgOIDNumeric, formatCode: int16(mode)}, pgWireCell{data: data})
			if err != nil || got != tc.want {
				t.Errorf("%s mode %d: %s %v, want %s", tc.text, mode, got, err, tc.want)
			}
		}
	}
	for _, bad := range [][]byte{nil, words(1, 0, 0, 0), words(1, 0, 0, 0, 10000), words(1, 0xffff, 0, 1, 5001), words(0, 0, 0xc000, 0), words(0, 0, 0, 0x4000)} {
		if _, err := binaryNumericRat(bad); err == nil {
			t.Errorf("accepted malformed or nonfinite numeric %x", bad)
		}
	}
}
