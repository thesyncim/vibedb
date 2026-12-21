//go:build linux || darwin

package storeio

import (
	"io"

	"golang.org/x/sys/unix"
)

// FDWriter writes complete buffers to a blocking file descriptor. The caller
// owns the descriptor and must keep it open until Write returns.
type FDWriter int

func (fd FDWriter) Write(p []byte) (int, error) {
	total := 0
	for total < len(p) {
		n, err := unix.Write(int(fd), p[total:])
		if n > 0 {
			total += n
		}
		if err == unix.EINTR {
			continue
		}
		if err != nil {
			return total, err
		}
		if n == 0 {
			return total, io.ErrShortWrite
		}
	}
	return total, nil
}
