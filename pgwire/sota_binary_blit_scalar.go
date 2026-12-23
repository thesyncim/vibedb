//go:build !goexperiment.simd || (!arm64 && !amd64)

package pgwire

func blitSwapInt32LEToBE(dst, src []byte, count int) {
	for i := range count {
		s := src[i*4:]
		d := dst[i*4:]
		d[0], d[1], d[2], d[3] = s[3], s[2], s[1], s[0]
	}
}

func blitSwapInt64LEToBE(dst, src []byte, count int) {
	for i := range count {
		s := src[i*8:]
		d := dst[i*8:]
		d[0], d[1], d[2], d[3] = s[7], s[6], s[5], s[4]
		d[4], d[5], d[6], d[7] = s[3], s[2], s[1], s[0]
	}
}

func blitFrameInt32LEToFields(dst, src []byte, count int) {
	for i := range count {
		s := src[i*4:]
		d := dst[i*8:]
		d[0], d[1], d[2], d[3] = 0, 0, 0, 4
		d[4], d[5], d[6], d[7] = s[3], s[2], s[1], s[0]
	}
}

func blitFrameInt64LEToFields(dst, src []byte, count int) {
	for i := range count {
		s := src[i*8:]
		d := dst[i*12:]
		d[0], d[1], d[2], d[3] = 0, 0, 0, 8
		d[4], d[5], d[6], d[7] = s[7], s[6], s[5], s[4]
		d[8], d[9], d[10], d[11] = s[3], s[2], s[1], s[0]
	}
}
