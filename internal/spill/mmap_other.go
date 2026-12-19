//go:build !unix

package spill

import "os"

const supported = false

func mapRegion(*os.File, uint64, int) ([]byte, error) { return nil, ErrUnsupported }

func retireRegion([]byte) {}

func trimRegion([]byte) {}
