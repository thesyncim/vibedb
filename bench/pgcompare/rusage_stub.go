//go:build !unix

package pgcompare

import "os"

func rusageMaxRSSKB(_ *os.ProcessState) int64 {
	return 0
}
