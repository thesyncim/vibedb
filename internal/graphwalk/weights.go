package graphwalk

import "encoding/binary"

// Count whole blocks that cannot improve a known path. Equal cost may
// improve the tie break. Signed comparisons also stop on invalid weights
// with bit 63 set so the scalar decoder can report them.
func skipWeightsScalar(data []byte, bound int64, stride int) int {
	if stride < 64 || stride > len(data) {
		return 0
	}
	i := 0
	for len(data)-i >= stride {
		b := data[i : i+64]
		if int64(binary.LittleEndian.Uint64(b[0:])) <= bound ||
			int64(binary.LittleEndian.Uint64(b[8:])) <= bound ||
			int64(binary.LittleEndian.Uint64(b[16:])) <= bound ||
			int64(binary.LittleEndian.Uint64(b[24:])) <= bound ||
			int64(binary.LittleEndian.Uint64(b[32:])) <= bound ||
			int64(binary.LittleEndian.Uint64(b[40:])) <= bound ||
			int64(binary.LittleEndian.Uint64(b[48:])) <= bound ||
			int64(binary.LittleEndian.Uint64(b[56:])) <= bound {
			break
		}
		i += stride
	}
	return i
}
