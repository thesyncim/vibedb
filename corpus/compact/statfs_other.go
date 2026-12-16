//go:build !darwin && !linux

package compact

// freeBytes reports that free space cannot be measured on this platform, so
// the preflight is skipped.
func freeBytes(string) (free uint64, known bool, err error) {
	return 0, false, nil
}
