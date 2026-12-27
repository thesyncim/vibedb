//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package pgdump

import (
	"simd/archsimd"

	"github.com/thesyncim/vibedb/internal/textscan"
)

func findSQLNormalSpecial(b []byte) int {
	n := len(b)
	if n < 16 {
		return findSQLNormalSpecialScalar(b)
	}
	vSpace := archsimd.BroadcastUint8x16(0x21)
	vSemi := archsimd.BroadcastUint8x16(';')
	vDash := archsimd.BroadcastUint8x16('-')
	vSlash := archsimd.BroadcastUint8x16('/')
	vSQuote := archsimd.BroadcastUint8x16('\'')
	vDQuote := archsimd.BroadcastUint8x16('"')
	vDollar := archsimd.BroadcastUint8x16('$')
	vCase := archsimd.BroadcastUint8x16(0x20)
	vE := archsimd.BroadcastUint8x16('e')
	i := 0
	for n-i >= 16 {
		v := archsimd.LoadUint8x16Array((*[16]uint8)(b[i:]))
		m := v.Less(vSpace).
			Or(v.Equal(vSemi)).
			Or(v.Equal(vDash)).
			Or(v.Equal(vSlash)).
			Or(v.Equal(vSQuote)).
			Or(v.Equal(vDQuote)).
			Or(v.Equal(vDollar)).
			Or(v.Or(vCase).Equal(vE))
		if p := textscan.MaskFirstByte(m); p >= 0 {
			return i + p
		}
		i += 16
	}
	if tail := findSQLNormalSpecialScalar(b[i:]); tail >= 0 {
		return i + tail
	}
	return -1
}
