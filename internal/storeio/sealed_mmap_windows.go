//go:build windows

package storeio

import (
	"os"
	"unsafe"

	"golang.org/x/sys/windows"
)

type mmapPlatformHandle struct {
	mapping windows.Handle
	addr    uintptr
	mapped  bool
}

func (h mmapPlatformHandle) isOSMapped() bool { return h.mapped }

func mmapFileReadOnly(f *os.File, size int) ([]byte, mmapPlatformHandle, error) {
	h, err := windows.CreateFileMapping(windows.Handle(f.Fd()), nil, windows.PAGE_READONLY, 0, 0, nil)
	if err != nil {
		return nil, mmapPlatformHandle{}, err
	}
	addr, err := windows.MapViewOfFile(h, windows.FILE_MAP_READ, 0, 0, uintptr(size))
	if err != nil {
		_ = windows.CloseHandle(h)
		return nil, mmapPlatformHandle{}, err
	}
	ptr := (*byte)(unsafe.Add(nil, addr))
	raw := unsafe.Slice(ptr, size)
	return raw[:size:size], mmapPlatformHandle{mapping: h, addr: addr, mapped: true}, nil
}

func munmapRegion(_ []byte, h mmapPlatformHandle) error {
	if !h.mapped {
		return nil
	}
	unmapErr := windows.UnmapViewOfFile(h.addr)
	closeErr := windows.CloseHandle(h.mapping)
	if unmapErr != nil {
		return unmapErr
	}
	return closeErr
}

func madviseRandomRegion([]byte) error     { return nil }
func madviseSequentialRegion([]byte) error { return nil }
func prewarmRegion([]byte) error           { return nil }

func mlockRegion(b []byte) error {
	if len(b) == 0 {
		return nil
	}
	return windows.VirtualLock(uintptr(unsafe.Pointer(unsafe.SliceData(b))), uintptr(len(b)))
}

func syncDirPlatform(string) error { return nil }
