//go:build windows

package durable

import (
	"errors"
	"os"

	"golang.org/x/sys/windows"
)

// Go's ordinary Windows open shares reads and writes but not deletion, and
// Windows treats both unlinking a name and replacing it by rename as delete
// access. Tin base files are therefore opened with FILE_SHARE_DELETE: the
// saver renames a new sidecar over a name cached builds still read, and the
// compactor unlinks a scratch base it keeps reading.

// openTinBaseFile opens a sidecar for reading with deletion shared.
func openTinBaseFile(name string) (*os.File, error) {
	return openTinSharedDelete(name, windows.GENERIC_READ)
}

// createTinScratchFile creates a compaction scratch base with deletion
// shared: os.CreateTemp claims the unique name, and the claimed file is
// reopened read-write with FILE_SHARE_DELETE.
func createTinScratchFile(dir, pattern string) (*os.File, error) {
	claimed, err := os.CreateTemp(dir, pattern)
	if err != nil {
		return nil, err
	}
	name := claimed.Name()
	if err := claimed.Close(); err != nil {
		return nil, errors.Join(err, os.Remove(name))
	}
	f, err := openTinSharedDelete(name, windows.GENERIC_READ|windows.GENERIC_WRITE)
	if err != nil {
		return nil, errors.Join(err, os.Remove(name))
	}
	return f, nil
}

func openTinSharedDelete(name string, access uint32) (*os.File, error) {
	path, err := windows.UTF16PtrFromString(name)
	if err != nil {
		return nil, &os.PathError{Op: "open", Path: name, Err: err}
	}
	handle, err := windows.CreateFile(
		path,
		access,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE,
		nil,
		windows.OPEN_EXISTING,
		windows.FILE_ATTRIBUTE_NORMAL,
		0,
	)
	if err != nil {
		return nil, &os.PathError{Op: "open", Path: name, Err: err}
	}
	f := os.NewFile(uintptr(handle), name)
	if f == nil {
		return nil, errors.Join(errors.New("vibedb: wrap tin base handle"), windows.CloseHandle(handle))
	}
	return f, nil
}
