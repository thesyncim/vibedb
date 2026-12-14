//go:build !darwin && !dragonfly && !freebsd && !linux && !netbsd && !openbsd

package manifest

import "os"

// crossProcessPinsSupported reports whether this platform provides the
// advisory whole-file locks that cross-process reader pins are built on.
const crossProcessPinsSupported = false

func lockFileShared(*os.File) error { return ErrReaderUnsupported }

func lockFileExclusive(*os.File) error { return ErrReaderUnsupported }

func tryLockFileExclusive(*os.File) (bool, error) { return false, ErrReaderUnsupported }

func unlockFile(*os.File) error { return ErrReaderUnsupported }

func openPinsFile(*os.Root, string, int) (*os.File, error) { return nil, ErrReaderUnsupported }
