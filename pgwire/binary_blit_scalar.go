//go:build !goexperiment.simd || (!arm64 && !amd64)

package pgwire

func blitSwapInt32LEToBE(dst, src []byte, count int) {
	if count > 0 {
		_ = dst[count*4-1]
		_ = src[count*4-1]
		blitSwapInt32Tail(dst, src, 0, count)
	}
}

func blitSwapInt64LEToBE(dst, src []byte, count int) {
	if count > 0 {
		_ = dst[count*8-1]
		_ = src[count*8-1]
		blitSwapInt64Tail(dst, src, 0, count)
	}
}

func blitFrameInt32LEToFields(dst, src []byte, count int) {
	if count > 0 {
		_ = dst[count*8-1]
		_ = src[count*4-1]
		blitFrameInt32Tail(dst, src, 0, count)
	}
}

func blitFrameInt64LEToFields(dst, src []byte, count int) {
	if count > 0 {
		_ = dst[count*12-1]
		_ = src[count*8-1]
		blitFrameInt64Tail(dst, src, 0, count)
	}
}
