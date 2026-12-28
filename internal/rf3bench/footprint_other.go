//go:build !unix

package rf3bench

import "io/fs"

func allocatedFileBytes(_ fs.FileInfo, fallback uint64) uint64 {
	return fallback
}
