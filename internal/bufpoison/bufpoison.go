// Package bufpoison overwrites reused buffers in race builds and in builds
// with the bufpoison tag, so that a test reading one after its request has
// ended sees garbage instead of bytes that happen to be right still.
package bufpoison

// Pattern is the byte Fill writes. It is no valid UTF-8, JSON or length.
const Pattern = 0xDB

// Fill overwrites b up to its capacity. It does nothing unless Enabled.
func Fill(b []byte) {
	if !Enabled {
		return
	}
	b = b[:cap(b)]
	for i := range b {
		b[i] = Pattern
	}
}
