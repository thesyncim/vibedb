//go:build !darwin && !linux

package pageio

import "os"

// DataSync flushes file via os.File.Sync on platforms without Darwin/Linux fast paths.
func DataSync(file *os.File) error { return file.Sync() }

// FullSync flushes file via os.File.Sync on platforms without Darwin/Linux fast paths.
func FullSync(file *os.File) error { return file.Sync() }

// FilesystemSync flushes file via os.File.Sync on platforms without Darwin/Linux fast paths.
func FilesystemSync(file *os.File) error { return file.Sync() }

// DataBarrier delegates to DataSync.
func DataBarrier(file *os.File) error { return DataSync(file) }
