//go:build darwin

package storeio

import (
	"os"

	"github.com/thesyncim/vibedb/internal/pageio"
)

func dataSync(file *os.File) error { return pageio.DataSync(file) }

func syncDataFD(descriptor int) error { return pageio.SyncDataFD(descriptor) }

func filesystemSync(file *os.File) error { return pageio.FilesystemSync(file) }

func dataBarrier(file *os.File) error { return pageio.DataBarrier(file) }
