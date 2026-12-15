//go:build !darwin && !dragonfly && !freebsd && !linux && !netbsd && !openbsd

package vgraph

import "errors"

// MapGraphWork provisions a temporary, unlinked workspace for graph arrays.
func MapGraphWork(string, int) ([]byte, func() error, error) { return nil, nil, errors.ErrUnsupported }
