//go:build !unix

package main

import "io/fs"

// allocatedBytes falls back to the apparent size where block counts are not
// exposed.
func allocatedBytes(info fs.FileInfo) int64 { return info.Size() }
