//go:build linux

package resourceguard

import (
	"io"
	"os"
	"sync"
)

// procSelfStatus is one process-lifetime descriptor shared by every Guard:
// pread at offset 0 regenerates the seq_file, and concurrent ReadAt calls are
// safe because each Guard reads into its own buffer. nil when it cannot be
// opened, which selects the portable fallback.
var procSelfStatus = sync.OnceValue(func() io.ReaderAt {
	file, err := os.Open("/proc/self/status")
	if err != nil {
		return nil
	}
	return file
})
