//go:build !linux

package driver

import (
	"errors"
	"os"
)

// allocateSpill reports that this platform cannot allocate a file range in
// place (darwin's F_PREALLOCATE only extends the physical end of file); the
// caller writes zeros instead.
func allocateSpill(*os.File, uint64, uint64) error {
	return errors.ErrUnsupported
}
