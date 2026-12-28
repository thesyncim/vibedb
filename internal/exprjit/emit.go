package exprjit

import (
	"encoding/binary"
	"fmt"
)

// ARM64 and RISC-V both emit fixed-width little-endian instructions. Run
// the kernel-specific verifier before allocating the executable byte stream.
func finalizeWords(words []uint32, verify func([]uint32) error, label string) ([]uint32, []byte, error) {
	if err := verify(words); err != nil {
		if label == "" {
			return nil, nil, err
		}
		return nil, nil, fmt.Errorf("%w (%s, words=%d)", err, label, len(words))
	}
	raw := make([]byte, len(words)*4)
	for i, w := range words {
		binary.LittleEndian.PutUint32(raw[i*4:], w)
	}
	return words, raw, nil
}
