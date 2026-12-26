//go:build !linux

package pgcompare

import (
	"os/exec"
	"strconv"
	"strings"
)

// The system does not tell shared pages apart, so the backends of PostgreSQL
// are missing.
const memoryRow = "Memory: Peak RSS of the main process, without PG's backends"

func readServerMemoryKB(pid int) int64 {
	out, err := exec.Command("ps", "-o", "rss=", "-p", strconv.Itoa(pid)).Output()
	if err != nil {
		return 0
	}
	n, err := strconv.ParseInt(strings.TrimSpace(string(out)), 10, 64)
	if err != nil || n < 0 {
		return 0
	}
	return n
}
