package pgcompare

import (
	"bytes"
	"os"
	"path/filepath"
	"strconv"
)

const memoryRow = "Memory: Server peak, all processes (PSS)"

// readServerMemoryKB is the memory of the server and the processes it started,
// such as the backends of PostgreSQL. A page that several share counts once.
func readServerMemoryKB(pid int) int64 {
	total := readPSSKB(strconv.Itoa(pid))
	stats, _ := filepath.Glob("/proc/[0-9]*/stat")
	for _, path := range stats {
		stat, err := os.ReadFile(path)
		if err != nil {
			continue // the process ended
		}
		// pid (name) state parent …, and the name may hold anything.
		fields := bytes.Fields(stat[bytes.LastIndexByte(stat, ')')+1:])
		if len(fields) > 1 && string(fields[1]) == strconv.Itoa(pid) {
			total += readPSSKB(filepath.Base(filepath.Dir(path)))
		}
	}
	return total
}

func readPSSKB(pid string) int64 {
	rollup, err := os.ReadFile("/proc/" + pid + "/smaps_rollup")
	if err != nil {
		return 0
	}
	for line := range bytes.Lines(rollup) {
		if value, ok := bytes.CutPrefix(line, []byte("Pss:")); ok {
			n, _ := strconv.ParseInt(string(bytes.TrimSpace(bytes.TrimSuffix(bytes.TrimSpace(value), []byte("kB")))), 10, 64)
			return n
		}
	}
	return 0
}
