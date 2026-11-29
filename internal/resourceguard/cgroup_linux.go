//go:build linux

package resourceguard

import "os"

func readCgroupMemoryLimit() uint64 {
	procCgroup, err := os.ReadFile("/proc/self/cgroup")
	if err != nil {
		return 0
	}
	mountInfo, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		return 0
	}
	return cgroupMemoryLimitFrom(string(procCgroup), string(mountInfo), os.ReadFile)
}
