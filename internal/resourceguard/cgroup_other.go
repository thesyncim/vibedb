//go:build !linux

package resourceguard

func readCgroupMemoryLimit() uint64 { return 0 }
