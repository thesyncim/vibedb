//go:build !linux

package storeio

import (
	"os"

	"github.com/thesyncim/vibekit/pageio"
)

func preallocateRecoveryJournal(file *os.File, size int64) error {
	return pageio.PreallocateExact(file, size)
}
