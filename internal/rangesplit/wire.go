package rangesplit

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"hash"
	"math"
	"slices"
)

// allocFrame grows dst by total bytes without allocating on warmed capacity.
// Callers must overwrite or clear the returned frame slice.
func allocFrame(dst []byte, total int) ([]byte, []byte) {
	start := len(dst)
	dst = slices.Grow(dst, total)
	dst = dst[:start+total]
	return dst, dst[start:]
}

func putFrameHeader(frame []byte, magic [8]byte, format, hdrOrKind uint16, total uint32) {
	copy(frame[:8], magic[:])
	binary.LittleEndian.PutUint16(frame[8:10], format)
	binary.LittleEndian.PutUint16(frame[10:12], hdrOrKind)
	binary.LittleEndian.PutUint32(frame[12:16], total)
}

func validFrameHeader(raw []byte, magic [8]byte, format, hdrOrKind uint16, minLen, maxLen int) bool {
	return len(raw) >= minLen && len(raw) <= maxLen &&
		bytes.Equal(raw[:8], magic[:]) &&
		binary.LittleEndian.Uint16(raw[8:10]) == format &&
		binary.LittleEndian.Uint16(raw[10:12]) == hdrOrKind &&
		uint64(binary.LittleEndian.Uint32(raw[12:16])) == uint64(len(raw))
}

func resetHasher(h *hash.Hash) hash.Hash {
	if *h == nil {
		*h = sha256.New()
	}
	(*h).Reset()
	return *h
}

func sealFrameDigest(h *hash.Hash, out *[sha256.Size]byte, domain, body []byte) {
	hasher := resetHasher(h)
	_, _ = hasher.Write(domain)
	_, _ = hasher.Write(body)
	_ = hasher.Sum(out[:0])
}

func verifyFrameDigest(h *hash.Hash, out *[sha256.Size]byte, domain, raw []byte) bool {
	if len(raw) < sha256.Size {
		return false
	}
	sealFrameDigest(h, out, domain, raw[:len(raw)-sha256.Size])
	return bytes.Equal(out[:], raw[len(raw)-sha256.Size:])
}

func verifyFrameDigestOneshot(domain, raw []byte) bool {
	var h hash.Hash
	var sum [sha256.Size]byte
	return verifyFrameDigest(&h, &sum, domain, raw)
}

func hashBeforeWitness(h hash.Hash, fixed []byte, witness TailBeforeWitness) {
	if !witness.Present {
		fixed[0] = 0
		_, _ = h.Write(fixed[:1])
		return
	}
	fixed[0] = 1
	copy(fixed[1:9], witness.Point[:])
	binary.LittleEndian.PutUint32(fixed[9:13], witness.DocumentBytes)
	copy(fixed[13:45], witness.Digest[:])
	_, _ = h.Write(fixed[:45])
}

func hashOptionalCaptureFrame(h hash.Hash, size *[8]byte, value []byte) {
	if value == nil {
		size[0] = 0
		_, _ = h.Write(size[:1])
		return
	}
	size[0] = 1
	_, _ = h.Write(size[:1])
	hashTailFrame(h, size, value)
}

// frameCodec is a stack-only bidirectional fixed-layout codec. Keeping its
// methods tiny lets Go inline them so callers never heap-escape field pointers.
type frameCodec struct {
	buf    []byte
	off    int
	encode bool
	ok     bool
}

func newEncoder(buf []byte) frameCodec { return frameCodec{buf: buf, encode: true, ok: true} }
func newDecoder(buf []byte) frameCodec { return frameCodec{buf: buf, ok: true} }

func (c *frameCodec) at(off int) { c.off = off }

func (c *frameCodec) u8(p *uint8) {
	if c.encode {
		c.buf[c.off] = *p
	} else {
		*p = c.buf[c.off]
	}
	c.off++
}

func (c *frameCodec) boolByte(p *bool) {
	if c.encode {
		if *p {
			c.buf[c.off] = 1
		} else {
			c.buf[c.off] = 0
		}
	} else {
		v := c.buf[c.off]
		if v > 1 {
			c.ok = false
		}
		*p = v == 1
	}
	c.off++
}

func (c *frameCodec) u16(p *uint16) {
	if c.encode {
		binary.LittleEndian.PutUint16(c.buf[c.off:], *p)
	} else {
		*p = binary.LittleEndian.Uint16(c.buf[c.off:])
	}
	c.off += 2
}

func (c *frameCodec) u32(p *uint32) {
	if c.encode {
		binary.LittleEndian.PutUint32(c.buf[c.off:], *p)
	} else {
		*p = binary.LittleEndian.Uint32(c.buf[c.off:])
	}
	c.off += 4
}

func (c *frameCodec) u64(p *uint64) {
	if c.encode {
		binary.LittleEndian.PutUint64(c.buf[c.off:], *p)
	} else {
		*p = binary.LittleEndian.Uint64(c.buf[c.off:])
	}
	c.off += 8
}

func (c *frameCodec) digest(p *[sha256.Size]byte) {
	if c.encode {
		copy(c.buf[c.off:c.off+sha256.Size], p[:])
	} else {
		copy(p[:], c.buf[c.off:c.off+sha256.Size])
	}
	c.off += sha256.Size
}

func (c *frameCodec) zero(n int) {
	if c.encode {
		clear(c.buf[c.off : c.off+n])
	} else if !allChildArtifactZero(c.buf[c.off : c.off+n]) {
		c.ok = false
	}
	c.off += n
}

func validAppliedTerm(applied, term uint64) bool {
	return applied != 0 && applied != math.MaxUint64 && term != 0 && term != math.MaxUint64
}

func validControlCut(c ChildArtifactSourceCut) bool {
	return c.DataChainDigest != ([sha256.Size]byte{}) && c.BaseDigest != ([sha256.Size]byte{}) &&
		c.EntryDigest != ([sha256.Size]byte{}) && validAppliedTerm(c.Applied, c.Term) &&
		c.RouteGeneration != 0
}

func validSourceCoordinates(c TailSourceCoordinates) bool {
	return c.OwnershipEpoch != 0 && c.RoutingVersion != 0 && c.RouteGeneration != 0
}
