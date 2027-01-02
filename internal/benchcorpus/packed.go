package benchcorpus

import "fmt"

// PackedLabel permutes all 2^width labels once per period. Two varying hex
// groups keep the 17-byte spelling while making a single packed dictionary
// smaller than a template with two separate parts.
func PackedLabel(row, width int) string {
	const salt = uint64(0x9e3779b97f4a7c15)
	id := uint64(row*73) & (1<<width - 1)
	v := (id + 1) * salt
	return fmt.Sprintf("%08x-%08x", v>>32, uint32(v))
}
