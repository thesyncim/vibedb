//go:build !linux

package storeio

import (
	"os"

	"github.com/thesyncim/vibedb/internal/pageio"
)

func preallocateRecoveryJournal(file *os.File, size int64) error {
	return pageio.PreallocateExact(file, size)
}
