package storeio

import "github.com/thesyncim/vibecodec/bwv1"

// BWV1 error, type, constant, and constructor aliases backed by
// github.com/thesyncim/vibecodec/bwv1.
var (
	ErrBWV1Corrupt = bwv1.ErrBWV1Corrupt
	ErrBWV1Op      = bwv1.ErrBWV1Op
)

type (
	BWV1Column = bwv1.BWV1Column
	BWV1Op     = bwv1.BWV1Op
)

const (
	BWV1OpEq      = bwv1.BWV1OpEq
	BWV1OpGT      = bwv1.BWV1OpGT
	BWV1OpGE      = bwv1.BWV1OpGE
	BWV1OpLT      = bwv1.BWV1OpLT
	BWV1OpLE      = bwv1.BWV1OpLE
	BWV1OpBetween = bwv1.BWV1OpBetween
)

func EncodeBWV1Int64(dst []byte, vals []int64) ([]byte, error) {
	return bwv1.EncodeBWV1Int64(dst, vals)
}

func EncodeBWV1Uint64(dst []byte, vals []uint64) ([]byte, error) {
	return bwv1.EncodeBWV1Uint64(dst, vals)
}

func OpenBWV1View(data []byte) (BWV1Column, error) {
	return bwv1.OpenBWV1View(data)
}
