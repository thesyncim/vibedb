//go:build !unix

package driver

import (
	"errors"
	"os"
)

const txSpillSupported = false

func mapSpillRegion(*os.File, uint64, int, bool) ([]byte, error) {
	return nil, errors.New("vibedb: transaction spill is not supported on this platform")
}

func retireSpillRegion([]byte) {}

func trimSpillRegion(*os.File, txSpillMapping) error { return nil }

func discardSpillPages([]byte) {}
