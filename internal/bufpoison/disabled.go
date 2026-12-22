//go:build !race && !bufpoison

package bufpoison

// Enabled reports whether Fill overwrites buffers.
const Enabled = false
