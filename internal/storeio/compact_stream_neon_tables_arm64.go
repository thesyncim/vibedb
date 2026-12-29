//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package storeio

var (
	compactPacked7NEONIndices0 = [16]uint8{
		0, 1, 0, 1, 1, 2, 2, 3,
		3, 4, 4, 5, 5, 6, 6, 7,
	}
	compactPacked7NEONIndices1 = [16]uint8{
		7, 8, 7, 8, 8, 9, 9, 10,
		10, 11, 11, 12, 12, 13, 13, 14,
	}
	compactPacked7NEONShifts = [8]int16{0, -7, -6, -5, -4, -3, -2, -1}

	compactPacked10NEONIndices = [16]uint8{
		0, 1, 1, 2, 2, 3, 3, 4,
		5, 6, 6, 7, 7, 8, 8, 9,
	}
	compactPacked10NEONIndicesOffset6 = [16]uint8{
		6, 7, 7, 8, 8, 9, 9, 10,
		11, 12, 12, 13, 13, 14, 14, 15,
	}
	compactPacked10NEONShifts = [8]int16{0, -2, -4, -6, 0, -2, -4, -6}
)
