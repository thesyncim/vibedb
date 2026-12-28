//go:build go1.27 && !go1.28 && goexperiment.simd && amd64

package zerospan

type block = scalarBlock
