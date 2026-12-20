//go:build !darwin && !dragonfly && !freebsd && !linux && !netbsd && !openbsd

package dbimage

import (
	"context"
	"github.com/thesyncim/vibedb/internal/storeio"
	"os"
)

func waitSupervisor(context.Context, *os.File) error { return storeio.ErrWriterLockUnsupported }
