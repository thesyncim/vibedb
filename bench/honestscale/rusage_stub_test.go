//go:build !unix

package honestscale

func maxRSSBytes() uint64 {
	return 0
}
