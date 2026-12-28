//go:build amd64 || arm64

package cpuwait

// Pause emits a single CPU spin-wait hint (PAUSE on amd64, YIELD on arm64)
// to reduce pipeline pressure and power draw while spinning on the local core.
func Pause()
