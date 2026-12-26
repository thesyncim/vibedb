package compact

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"hash"
	"io"
	"math"
	"math/bits"
)

// SetDigest is an exact, order-independent digest of a multiset of items: the
// item count plus a SHA-256 over the count and the 256-bit sum of the items'
// individual SHA-256 digests. Two multisets have equal SetDigests exactly when
// (up to SHA-256 collisions) they hold the same items with the same
// multiplicities, in any order.
type SetDigest struct {
	Count  uint64
	SHA256 string
}

// multisetHasher accumulates item digests by addition modulo 2^256, which is
// commutative (order-independent) and, unlike XOR, does not cancel duplicates.
type multisetHasher struct {
	acc [4]uint64
	n   uint64
}

func (h *multisetHasher) add(sum [sha256.Size]byte) {
	var carry uint64
	for i := range h.acc {
		h.acc[i], carry = bits.Add64(h.acc[i], binary.LittleEndian.Uint64(sum[i*8:]), carry)
	}
	h.n++
}

func (h *multisetHasher) digest(domain string) SetDigest {
	hash := sha256.New()
	hash.Write([]byte(domain))
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], h.n)
	hash.Write(buf[:])
	for _, limb := range h.acc {
		binary.LittleEndian.PutUint64(buf[:], limb)
		hash.Write(buf[:])
	}
	return SetDigest{Count: h.n, SHA256: hex.EncodeToString(hash.Sum(nil))}
}

// Digests summarizes a live document set independently of document order and
// of ordinals.
type Digests struct {
	// LiveSet covers (ExternalID, SHA-256(payload)) for every live document.
	LiveSet SetDigest
	// Lexical covers (ExternalID, Flags, TokenCount, sorted (term, tf) list) for
	// every live document, so equal digests imply identical lexical scores.
	Lexical SetDigest
	// Vectors covers (ExternalID, stored vector bytes) for every live document
	// that has a vector, so equal digests imply byte-identical vector codes.
	Vectors SetDigest
}

type digester struct {
	live, lex, vec multisetHasher
	h              hash.Hash
	scratch        []byte
}

func (d *digester) add(doc *Doc) {
	if d.h == nil {
		d.h = sha256.New()
	}
	h := d.h
	var ext [8]byte
	binary.LittleEndian.PutUint64(ext[:], doc.ExternalID)
	var u32 [4]byte

	payloadSum := sha256.Sum256(doc.Payload)
	h.Reset()
	h.Write([]byte("live\x00"))
	h.Write(ext[:])
	h.Write(payloadSum[:])
	var sum [sha256.Size]byte
	h.Sum(sum[:0])
	d.live.add(sum)

	h.Reset()
	h.Write([]byte("lex\x00"))
	h.Write(ext[:])
	binary.LittleEndian.PutUint32(u32[:], doc.Flags)
	h.Write(u32[:])
	binary.LittleEndian.PutUint32(u32[:], doc.TokenCount)
	h.Write(u32[:])
	for _, tf := range doc.Terms {
		binary.LittleEndian.PutUint32(u32[:], uint32(len(tf.Term)))
		h.Write(u32[:])
		_, _ = io.WriteString(h, tf.Term)
		binary.LittleEndian.PutUint32(u32[:], tf.TF)
		h.Write(u32[:])
	}
	h.Sum(sum[:0])
	d.lex.add(sum)

	if doc.Vector.IsZero() {
		return
	}
	h.Reset()
	h.Write([]byte("vec\x00"))
	h.Write(ext[:])
	if sq := doc.Vector.SQ8; sq != nil {
		h.Write([]byte{'q'})
		binary.LittleEndian.PutUint32(u32[:], math.Float32bits(sq.MinVal))
		h.Write(u32[:])
		binary.LittleEndian.PutUint32(u32[:], math.Float32bits(sq.Scale))
		h.Write(u32[:])
		h.Write(sq.Codes)
	} else {
		h.Write([]byte{'f'})
		need := len(doc.Vector.Float32) * 4
		if cap(d.scratch) < need {
			d.scratch = make([]byte, need)
		}
		buf := d.scratch[:need]
		for i, c := range doc.Vector.Float32 {
			binary.LittleEndian.PutUint32(buf[i*4:i*4+4], math.Float32bits(c))
		}
		h.Write(buf)
	}
	h.Sum(sum[:0])
	d.vec.add(sum)
}

func (d *digester) digests() Digests {
	return Digests{
		LiveSet: d.live.digest("compact.live-set.v1"),
		Lexical: d.lex.digest("compact.lexical.v1"),
		Vectors: d.vec.digest("compact.vectors.v1"),
	}
}

func digestDocs(docs []Doc) Digests {
	var d digester
	for i := range docs {
		d.add(&docs[i])
	}
	return d.digests()
}
