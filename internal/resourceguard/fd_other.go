//go:build !unix

package resourceguard

// FDSoftLimit reports no limit on platforms without RLIMIT_NOFILE.
func FDSoftLimit() (limit uint64, ok bool) { return 0, false }

// OpenFDCount reports no count on platforms without a descriptor directory.
func OpenFDCount() (count uint64, ok bool) { return 0, false }
