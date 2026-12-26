package resourceguard

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
)

// cgroupUnlimitedFloor treats any limit at or above 1 EiB as unlimited. cgroup
// v1 reports "no limit" as LONG_MAX rounded down to a page (9223372036854771712)
// and some runtimes write other near-max sentinels; no real host is that large.
const cgroupUnlimitedFloor = 1 << 60

var (
	cgroupMemoryOnce   sync.Once
	cgroupMemoryCached atomic.Uint64
)

// CgroupMemoryLimit returns the effective cgroup memory limit of this process
// in bytes, or 0 when none is finite or it cannot be determined. On Linux it
// is the minimum finite value of cgroup v2 memory.max and cgroup v1
// memory.limit_in_bytes over the process's own cgroup and every ancestor up to
// the controller mount, resolved through /proc/self/cgroup and
// /proc/self/mountinfo. Cached after the first call; call
// RefreshCgroupMemoryLimit to observe live container cgroup limit changes.
// Other platforms always return 0.
func CgroupMemoryLimit() uint64 {
	cgroupMemoryOnce.Do(func() {
		cgroupMemoryCached.Store(readCgroupMemoryLimit())
	})
	return cgroupMemoryCached.Load()
}

// RefreshCgroupMemoryLimit re-reads the process's live cgroup v2/v1 memory
// limit, updates the cached limit returned by CgroupMemoryLimit, and returns
// the newly observed limit in bytes (0 when unlimited or off-Linux).
func RefreshCgroupMemoryLimit() uint64 {
	cgroupMemoryOnce.Do(func() {})
	limit := readCgroupMemoryLimit()
	cgroupMemoryCached.Store(limit)
	return limit
}

// cgroupMount is one cgroup filesystem mount from /proc/self/mountinfo: Root is
// the cgroup path that appears at Point (non-"/" under a host-namespace bind).
type cgroupMount struct {
	Root  string
	Point string
}

// cgroupMemoryLimitFrom resolves the minimum finite memory limit from the text
// of /proc/self/cgroup and /proc/self/mountinfo, reading limit files through
// read (os.ReadFile in production, fixtures in tests). Returns 0 for none.
func cgroupMemoryLimitFrom(procCgroup, mountInfo string, read func(string) ([]byte, error)) uint64 {
	v2Path, v2OK, v1Path, v1OK := parseProcSelfCgroup(procCgroup)
	v2Mount, v2Mounted, v1Mount, v1Mounted := parseCgroupMounts(mountInfo)
	var limit uint64
	if v2OK && v2Mounted {
		limit = minFiniteLimit(limit, cgroupWalkLimit(v2Mount, v2Path, "memory.max", read))
	}
	if v1OK && v1Mounted {
		limit = minFiniteLimit(limit, cgroupWalkLimit(v1Mount, v1Path, "memory.limit_in_bytes", read))
	}
	return limit
}

// parseProcSelfCgroup extracts the unified (v2, "0::path") cgroup path and the
// v1 path of the hierarchy whose controller list contains "memory".
func parseProcSelfCgroup(content string) (v2Path string, v2OK bool, v1Path string, v1OK bool) {
	for line := range strings.SplitSeq(content, "\n") {
		id, rest, ok := strings.Cut(strings.TrimSpace(line), ":")
		if !ok {
			continue
		}
		controllers, path, ok := strings.Cut(rest, ":")
		if !ok || !strings.HasPrefix(path, "/") {
			continue
		}
		if id == "0" && controllers == "" {
			v2Path, v2OK = path, true
			continue
		}
		for controller := range strings.SplitSeq(controllers, ",") {
			if controller == "memory" {
				v1Path, v1OK = path, true
			}
		}
	}
	return v2Path, v2OK, v1Path, v1OK
}

// parseCgroupMounts finds the cgroup2 mount and the cgroup v1 mount carrying
// the memory controller. mountinfo fields: id parent major:minor root point
// options [optional...] - fstype source superoptions.
func parseCgroupMounts(mountInfo string) (v2 cgroupMount, v2OK bool, v1 cgroupMount, v1OK bool) {
	for line := range strings.SplitSeq(mountInfo, "\n") {
		fields := strings.Fields(line)
		separator := -1
		for index, field := range fields {
			if field == "-" {
				separator = index
				break
			}
		}
		if separator < 5 || separator+3 > len(fields) {
			continue
		}
		mount := cgroupMount{Root: unescapeMountField(fields[3]), Point: unescapeMountField(fields[4])}
		switch fields[separator+1] {
		case "cgroup2":
			if !v2OK {
				v2, v2OK = mount, true
			}
		case "cgroup":
			if v1OK {
				continue
			}
			for option := range strings.SplitSeq(fields[separator+3], ",") {
				if option == "memory" {
					v1, v1OK = mount, true
					break
				}
			}
		}
	}
	return v2, v2OK, v1, v1OK
}

// unescapeMountField decodes the kernel's octal escapes (\040 space, \011 tab,
// \012 newline, \134 backslash) in mountinfo path fields.
func unescapeMountField(field string) string {
	if !strings.Contains(field, `\`) {
		return field
	}
	var b strings.Builder
	for index := 0; index < len(field); index++ {
		if field[index] == '\\' && index+4 <= len(field) {
			if value, err := strconv.ParseUint(field[index+1:index+4], 8, 8); err == nil {
				b.WriteByte(byte(value))
				index += 3
				continue
			}
		}
		b.WriteByte(field[index])
	}
	return b.String()
}

// cgroupWalkLimit reads file in the process's cgroup directory and every
// ancestor up to and including the mount point, returning the minimum finite
// limit (0 for none). A cgroup path outside the mount's root (host-namespace
// path seen through a namespaced mount) resolves to the mount point itself, so
// a container's own limit at its namespace root is still found. Missing or
// unreadable files are skipped: the real root cgroup has no memory.max.
func cgroupWalkLimit(mount cgroupMount, cgroupPath, file string, read func(string) ([]byte, error)) uint64 {
	point := filepath.Clean(mount.Point)
	dir := point
	if relative, ok := cgroupRelative(mount.Root, cgroupPath); ok {
		dir = filepath.Join(point, filepath.FromSlash(relative))
		if dir != point && !strings.HasPrefix(dir, point+string(os.PathSeparator)) {
			dir = point
		}
	}
	var limit uint64
	for {
		if data, err := read(filepath.Join(dir, file)); err == nil {
			if value, finite := parseCgroupLimit(string(data)); finite {
				limit = minFiniteLimit(limit, value)
			}
		}
		if dir == point {
			return limit
		}
		parent := filepath.Dir(dir)
		if parent == dir || len(parent) < len(point) {
			return limit
		}
		dir = parent
	}
}

// cgroupRelative returns cgroupPath relative to the mount root when it lies
// inside it.
func cgroupRelative(root, cgroupPath string) (string, bool) {
	root = strings.TrimSuffix(root, "/")
	if root == "" {
		return strings.TrimPrefix(cgroupPath, "/"), true
	}
	if cgroupPath == root {
		return "", true
	}
	if strings.HasPrefix(cgroupPath, root+"/") {
		return cgroupPath[len(root)+1:], true
	}
	return "", false
}

// parseCgroupLimit parses one memory.max or memory.limit_in_bytes value.
// "max", malformed, zero, and values at or above cgroupUnlimitedFloor are not
// finite limits.
func parseCgroupLimit(text string) (uint64, bool) {
	text = strings.TrimSpace(text)
	if text == "" || text == "max" {
		return 0, false
	}
	value, err := strconv.ParseUint(text, 10, 64)
	if err != nil || value == 0 || value >= cgroupUnlimitedFloor {
		return 0, false
	}
	return value, true
}

// minFiniteLimit returns the smaller of two limits where 0 means unlimited.
func minFiniteLimit(a, b uint64) uint64 {
	switch {
	case a == 0:
		return b
	case b == 0:
		return a
	default:
		return min(a, b)
	}
}
