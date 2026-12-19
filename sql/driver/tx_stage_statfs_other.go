//go:build !unix

package driver

import "errors"

func diskAvailable(string) (uint64, error) { return 0, errors.ErrUnsupported }
