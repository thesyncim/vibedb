//go:build !go1.27 || go1.28 || !goexperiment.simd || (!arm64 && !amd64)

package query

import "bytes"

func textIndex(text, needle []byte) int { return bytes.Index(text, needle) }
