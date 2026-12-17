//go:build !linux && !darwin

package dbimage

import "os"

func clone(*os.File, string) bool { return false }
