//go:build !darwin && !dragonfly && !freebsd && !linux && !netbsd && !openbsd

package graph

import (
	"errors"
	"os"
)

func newShardFile(string) (*os.File, error) { return nil, errors.ErrUnsupported }
func mapShardFile(*os.File, int) ([]byte, func() error, error) {
	return nil, nil, errors.ErrUnsupported
}
