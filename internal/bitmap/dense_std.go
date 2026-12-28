//go:build !(go1.27 && !go1.28 && goexperiment.simd && (arm64 || amd64))

package bitmap

func andAny(dst, src *[ChunkWords]uint64) bool { return andAnyScalar(dst, src) }

func andNot(dst, src *[ChunkWords]uint64) { andNotScalar(dst, src) }

func orWords(dst, src []uint64) { orWordsScalar(dst, src) }
