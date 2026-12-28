package delta

import "testing"

func TestVisibleSumParity(t *testing.T) {
	values := make([]uint64, MVBLeafRows+20)
	for i := range values {
		values[i] = uint64(i+1) * 0x9e3779b97f4a7c15
	}
	m := NewMVCCBitset(3 * MVBLeafRows)
	for off := range 4 {
		for n := 0; n <= MVBLeafRows+16; n++ {
			if n > 129 && n < MVBLeafRows-16 {
				continue
			}
			v := values[off : off+n : off+n]
			want := sumVisibleScalar(v)
			if got := sumVisible(v); got != want {
				t.Fatalf("offset %d length %d got %d want %d", off, n, got, want)
			}
			if sum, count := m.ScanSum(0, v); sum != want || count != uint64(n) {
				t.Fatalf("offset %d length %d got (%d,%d) want (%d,%d)", off, n, sum, count, want, n)
			}
		}
	}
}
