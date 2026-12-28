//go:build !amd64 && !arm64

package cpuwait

// Pause is a no-op on architectures without a dedicated spin-wait assembly stub.
func Pause() {}
