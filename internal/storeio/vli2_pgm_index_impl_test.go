package storeio

import "github.com/thesyncim/vibecodec/vli2"

// VLI2 re-exports github.com/thesyncim/vibecodec/vli2 using zero-overhead type
// aliases and direct inlineable function wrappers.

const (
	VLI2Magic          = vli2.VLI2Magic
	VLI2Version        = vli2.VLI2Version
	VLI2DefaultEpsilon = vli2.VLI2DefaultEpsilon
	VLI2MaxEpsilon     = vli2.VLI2MaxEpsilon
)

var (
	ErrVLI2Corrupt        = vli2.ErrVLI2Corrupt
	ErrVLI2Unsorted       = vli2.ErrVLI2Unsorted
	ErrVLI2InvalidEpsilon = vli2.ErrVLI2InvalidEpsilon
)

type VLI2View = vli2.VLI2View

func BuildVLI2Uint64Into(dst []byte, keys []uint64, epsilon uint32) ([]byte, VLI2View, error) {
	return vli2.BuildVLI2Uint64Into(dst, keys, epsilon)
}

func BuildVLI2Int64Into(dst []byte, keys []int64, epsilon uint32) ([]byte, VLI2View, error) {
	return vli2.BuildVLI2Int64Into(dst, keys, epsilon)
}

func OpenVLI2View(raw []byte) (VLI2View, error) {
	return vli2.OpenVLI2View(raw)
}

func OpenVLI2ViewInto(raw []byte, dst *VLI2View) error {
	return vli2.OpenVLI2ViewInto(raw, dst)
}
