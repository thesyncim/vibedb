package bitmap

func andAnyScalar(dst, src *[ChunkWords]uint64) bool {
	var any uint64
	for i := range dst {
		dst[i] &= src[i]
		any |= dst[i]
	}
	return any != 0
}

func andNotScalar(dst, src *[ChunkWords]uint64) {
	for i := range dst {
		dst[i] &^= src[i]
	}
}

func orWordsScalar(dst, src []uint64) {
	for i := range dst {
		dst[i] |= src[i]
	}
}
