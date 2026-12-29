package splitcontroller

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"slices"
)

func allZero(raw []byte) bool {
	for _, value := range raw {
		if value != 0 {
			return false
		}
	}
	return true
}

func envelopeDigest(domain, body []byte) [sha256.Size]byte {
	hash := sha256.New()
	_, _ = hash.Write(domain)
	_, _ = hash.Write(body)
	var digest [sha256.Size]byte
	_ = hash.Sum(digest[:0])
	return digest
}

func allocSlice(dst []byte, total int) ([]byte, []byte) {
	start := len(dst)
	dst = slices.Grow(dst, total)
	dst = dst[:start+total]
	return dst, dst[start:]
}

func sealFixedEnvelope(
	dst []byte,
	magic [8]byte,
	format, headerField uint16,
	total int,
	domain []byte,
	fill func(raw []byte),
) []byte {
	dst, raw := allocSlice(dst, total)
	clear(raw[:16])
	copy(raw[:8], magic[:])
	binary.LittleEndian.PutUint16(raw[8:10], format)
	binary.LittleEndian.PutUint16(raw[10:12], headerField)
	binary.LittleEndian.PutUint32(raw[12:16], uint32(total))
	bodyEnd := total - sha256.Size
	fill(raw[:bodyEnd])
	digest := envelopeDigest(domain, raw[:bodyEnd])
	copy(raw[bodyEnd:], digest[:])
	return dst
}

func verifyFixedEnvelope(
	raw []byte,
	magic [8]byte,
	format, headerField uint16,
	minLen, maxLen int,
	domain []byte,
) ([]byte, bool) {
	if len(raw) < minLen || len(raw) > maxLen ||
		!bytes.Equal(raw[:8], magic[:]) ||
		binary.LittleEndian.Uint16(raw[8:10]) != format ||
		binary.LittleEndian.Uint16(raw[10:12]) != headerField ||
		uint64(binary.LittleEndian.Uint32(raw[12:16])) != uint64(len(raw)) {
		return nil, false
	}
	bodyEnd := len(raw) - sha256.Size
	digest := envelopeDigest(domain, raw[:bodyEnd])
	if !bytes.Equal(digest[:], raw[bodyEnd:]) {
		return nil, false
	}
	return raw[:bodyEnd], true
}

func sealMagicEnvelope(dst []byte, magic [8]byte, total int, domain []byte, fill func(raw []byte)) []byte {
	dst, raw := allocSlice(dst, total)
	clear(raw[:8])
	copy(raw[:8], magic[:])
	bodyEnd := total - sha256.Size
	fill(raw[:bodyEnd])
	digest := envelopeDigest(domain, raw[:bodyEnd])
	copy(raw[bodyEnd:], digest[:])
	return dst
}

func verifyMagicEnvelope(raw []byte, magic [8]byte, total int, domain []byte) ([]byte, bool) {
	if len(raw) != total || !bytes.Equal(raw[:8], magic[:]) {
		return nil, false
	}
	bodyEnd := total - sha256.Size
	digest := envelopeDigest(domain, raw[:bodyEnd])
	if !bytes.Equal(digest[:], raw[bodyEnd:]) {
		return nil, false
	}
	return raw[:bodyEnd], true
}
