//go:build linux

package storeio

import (
	"os"

	"github.com/thesyncim/vibedb/internal/pageio"
)

func dataSync(file *os.File) error { return pageio.DataSync(file) }

func filesystemSync(file *os.File) error { return pageio.FilesystemSync(file) }

func dataBarrier(file *os.File) error { return pageio.DataBarrier(file) }

func syncDataFD(fd int) error { return pageio.SyncDataFD(fd) }
