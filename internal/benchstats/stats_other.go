//go:build !linux && !darwin

package benchstats

import (
	"io/fs"
	"time"
)

// DiskBytes falls back to apparent size without Unix block counts.
func DiskBytes(info fs.FileInfo) int64 { return info.Size() }
func ProcessCPU() time.Duration        { return 0 }
