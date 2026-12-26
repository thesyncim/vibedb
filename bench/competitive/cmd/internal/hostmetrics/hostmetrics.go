// Package hostmetrics exposes the small set of host measurements whose
// semantics are strong enough for competitive benchmark guards.
package hostmetrics

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"runtime"
	"strconv"
	"strings"
)

// PhysicalWriteSource returns the canonical provenance label for Linux
// /proc/self/io write_bytes measurements.
func PhysicalWriteSource(known bool) string {
	if known {
		return "linux-proc-self-io-write_bytes"
	}
	return "unavailable"
}

// PhysicalWriteCounter brackets an interval measured with LinuxPhysicalWriteBytes.
type PhysicalWriteCounter struct {
	before int64
	known  bool
}

// StartPhysicalWriteCounter samples Linux /proc/self/io write_bytes. When
// require is true and the counter is unavailable, it fails closed.
func StartPhysicalWriteCounter(require bool) (PhysicalWriteCounter, error) {
	before, known, err := LinuxPhysicalWriteBytes()
	if err != nil {
		return PhysicalWriteCounter{}, err
	}
	if require && !known {
		return PhysicalWriteCounter{}, errors.New("Linux /proc/self/io write_bytes is required")
	}
	return PhysicalWriteCounter{before: before, known: known}, nil
}

// Finish samples Linux /proc/self/io write_bytes again, computes the delta,
// and enforces regression, availability, nonzero, and upper-bound checks.
// A zero or negative maxBytes disables the upper-bound check.
func (c PhysicalWriteCounter) Finish(require, requireNonZero bool, maxBytes int64) (int64, bool, error) {
	after, afterKnown, err := LinuxPhysicalWriteBytes()
	if err != nil {
		return 0, false, err
	}
	known := c.known && afterKnown
	if !known {
		if require {
			return 0, false, errors.New("Linux /proc/self/io write_bytes became unavailable")
		}
		return 0, false, nil
	}
	delta := after - c.before
	if delta < 0 {
		return 0, false, errors.New("Linux /proc/self/io write_bytes counter regressed")
	}
	if require && requireNonZero && delta == 0 {
		return 0, false, errors.New("Linux /proc/self/io write_bytes reported zero")
	}
	if maxBytes > 0 && delta > maxBytes {
		return 0, false, fmt.Errorf("physical writes %d exceed hard bound %d", delta, maxBytes)
	}
	return delta, true, nil
}

// LinuxPhysicalWriteBytes reports storage-layer bytes charged to this process
// by /proc/self/io. It excludes writes satisfied without reaching the block
// layer and is therefore never labelled as device or media bytes.
func LinuxPhysicalWriteBytes() (int64, bool, error) {
	if runtime.GOOS != "linux" {
		return 0, false, nil
	}
	f, err := os.Open("/proc/self/io")
	if os.IsNotExist(err) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	defer f.Close()
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		name, value, ok := strings.Cut(scanner.Text(), ":")
		if !ok || name != "write_bytes" {
			continue
		}
		n, err := strconv.ParseInt(strings.TrimSpace(value), 10, 64)
		return n, true, err
	}
	if err := scanner.Err(); err != nil {
		return 0, false, err
	}
	return 0, false, fmt.Errorf("/proc/self/io has no write_bytes field")
}
