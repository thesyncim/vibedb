package driver

import (
	"bytes"
	"crypto/sha256"
	"fmt"
)

const (
	integrityEnvelopeMagicBytes  = 8
	integrityEnvelopeHeaderBytes = integrityEnvelopeMagicBytes + sha256.Size
)

var (
	catalogEnvelopeMagic   = [integrityEnvelopeMagicBytes]byte{'V', 'D', 'B', 'C', 'A', 'T', 0, 1}
	catalogEnvelopeDomain  = []byte("vibedb/sql/catalog/1\x00")
	sequenceEnvelopeMagic  = [integrityEnvelopeMagicBytes]byte{'V', 'D', 'B', 'S', 'E', 'Q', 0, 1}
	sequenceEnvelopeDomain = []byte("vibedb/sql/sequences/1\x00")
)

func computeIntegrityEnvelopeDigest(
	domain []byte,
	magic [integrityEnvelopeMagicBytes]byte,
	payload []byte,
) [sha256.Size]byte {
	h := sha256.New()
	_, _ = h.Write(domain)
	_, _ = h.Write(magic[:])
	_, _ = h.Write(payload)
	var sum [sha256.Size]byte
	_ = h.Sum(sum[:0])
	return sum
}

func wrapIntegrityEnvelope(
	domain []byte,
	magic [integrityEnvelopeMagicBytes]byte,
	payload []byte,
) []byte {
	sum := computeIntegrityEnvelopeDigest(domain, magic, payload)
	out := make([]byte, integrityEnvelopeHeaderBytes+len(payload))
	copy(out[:integrityEnvelopeMagicBytes], magic[:])
	copy(out[integrityEnvelopeMagicBytes:integrityEnvelopeHeaderBytes], sum[:])
	copy(out[integrityEnvelopeHeaderBytes:], payload)
	return out
}

func unwrapIntegrityEnvelope(
	raw []byte,
	domain []byte,
	magic [integrityEnvelopeMagicBytes]byte,
	corruptErr error,
) ([]byte, error) {
	if len(raw) <= integrityEnvelopeHeaderBytes {
		return nil, fmt.Errorf("%w: truncated envelope (%d bytes)", corruptErr, len(raw))
	}
	if !bytes.Equal(raw[:integrityEnvelopeMagicBytes], magic[:]) {
		return nil, fmt.Errorf("%w: invalid envelope header", corruptErr)
	}
	payload := raw[integrityEnvelopeHeaderBytes:]
	want := computeIntegrityEnvelopeDigest(domain, magic, payload)
	if !bytes.Equal(raw[integrityEnvelopeMagicBytes:integrityEnvelopeHeaderBytes], want[:]) {
		return nil, fmt.Errorf("%w: SHA-256 checksum mismatch", corruptErr)
	}
	return payload, nil
}

func wrapCatalogEnvelope(payload []byte) []byte {
	return wrapIntegrityEnvelope(catalogEnvelopeDomain, catalogEnvelopeMagic, payload)
}

func unwrapCatalogEnvelope(raw []byte) ([]byte, error) {
	return unwrapIntegrityEnvelope(raw, catalogEnvelopeDomain, catalogEnvelopeMagic, ErrCatalogCorrupt)
}

// UnwrapCatalogEnvelope verifies and strips the domain-separated SHA-256
// integrity envelope from a persisted SQL catalog file, returning the
// underlying canonical JSON payload.
func UnwrapCatalogEnvelope(raw []byte) ([]byte, error) {
	return unwrapCatalogEnvelope(raw)
}

func wrapSequenceEnvelope(payload []byte) []byte {
	return wrapIntegrityEnvelope(sequenceEnvelopeDomain, sequenceEnvelopeMagic, payload)
}

func unwrapSequenceEnvelope(raw []byte) ([]byte, error) {
	return unwrapIntegrityEnvelope(raw, sequenceEnvelopeDomain, sequenceEnvelopeMagic, ErrSequenceStateCorrupt)
}
