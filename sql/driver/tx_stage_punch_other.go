//go:build !darwin && !linux

package driver

import (
	"errors"
	"os"
)

// punchSpill reports that this platform cannot deallocate a file range; a
// stage then keeps its space until it is removed.
func punchSpill(*os.File, uint64, uint64) error {
	return errors.ErrUnsupported
}
