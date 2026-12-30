//go:build darwin

package storeio

import (
	"os"

	"github.com/thesyncim/vibekit/pageio"
)

// PreallocateFile reserves physical storage for at least minBytes on f without
// extending its logical size. Delegates to internal/pageio.
func PreallocateFile(f *os.File, minBytes int64) error {
	return pageio.PreallocateFile(f, minBytes)
}

func preallocatePortableFile(file *os.File, target int64) error {
	return growPortableFile(file, target)
}
