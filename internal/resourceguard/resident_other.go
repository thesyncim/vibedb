//go:build !linux

package resourceguard

import "io"

// procSelfStatus reports no resident source; the portable fallback is used.
func procSelfStatus() io.ReaderAt { return nil }
