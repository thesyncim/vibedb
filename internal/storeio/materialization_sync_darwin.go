//go:build darwin

package storeio

import (
	"os"

	"github.com/thesyncim/vibedb/internal/pageio"
)

func materializationPhaseBarrier(file *os.File) error {
	return pageio.DataBarrier(file)
}

func materializationSync(file *os.File) error {
	return pageio.DataSync(file)
}
