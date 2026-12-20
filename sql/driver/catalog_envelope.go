package driver

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"

	"github.com/thesyncim/vibedb/internal/storeio"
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
	data, _, err := splitCatalogCommit(raw)
	return data, err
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

// The staged catalog is synced before publication. Its job frame shares
// the checksum and rename, so a crash cannot publish just the outcome.
var catalogCommitMagic = [8]byte{'V', 'D', 'B', 'C', 'A', 'T', 0, 2}
var catalogCommitDomain = []byte("vibedb/sql/catalog/2\x00")

var catalogJobKey = []byte("sql/jobs")

const catalogJobSector = 512

func wrapCatalogCommit(buf, payload, jobs []byte) ([]byte, error) {
	if len(jobs) == 0 {
		return wrapCatalogEnvelope(payload), nil
	}
	if len(jobs) < 13 {
		return nil, ErrCatalogCorrupt
	}
	revision := binary.LittleEndian.Uint64(jobs[1:])
	n := storeio.RecoveryRecordPaddedSize(catalogJobSector, len(catalogJobKey), len(jobs))
	size := integrityEnvelopeHeaderBytes + 8 + n + len(payload)
	if cap(buf) < size {
		buf = make([]byte, size)
	}
	raw := buf[:size]
	body := raw[integrityEnvelopeHeaderBytes:]
	binary.LittleEndian.PutUint64(body, revision)
	_, err := storeio.EncodeRecoveryRecord(body[8:8+n], catalogJobSector, storeio.RecoveryRecord{
		Kind: storeio.RecoveryRecordKindPut, Sequence: revision, Generation: revision, Key: catalogJobKey, Value: jobs,
	})
	if err != nil {
		return nil, err
	}
	copy(body[8+n:], payload)
	sum := computeIntegrityEnvelopeDigest(catalogCommitDomain, catalogCommitMagic, body)
	copy(raw, catalogCommitMagic[:])
	copy(raw[8:], sum[:])
	return raw, nil
}

const promotionMarker = "VIBEDB-PROMOTED-1 "
const promotionFenceBytes = len(promotionMarker) + 64 + 1

func splitCatalogCommit(raw []byte) ([]byte, []byte, error) {
	if bytes.HasPrefix(raw, []byte(promotionMarker)) {
		if len(raw) <= promotionFenceBytes || raw[promotionFenceBytes-1] != '\n' {
			return nil, nil, ErrCatalogCorrupt
		}
		// Check the original envelope exactly once. Nested fences are invalid.
		if _, _, err := splitUnfencedCatalogCommit(raw[promotionFenceBytes:]); err != nil {
			return nil, nil, err
		}
		return nil, nil, fmt.Errorf("%w: source catalog retired by promotion job %q", ErrDirectWriteFenced, raw[len(promotionMarker):promotionFenceBytes-1])
	}
	return splitUnfencedCatalogCommit(raw)
}

func splitUnfencedCatalogCommit(raw []byte) ([]byte, []byte, error) {
	if !bytes.HasPrefix(raw, catalogCommitMagic[:]) {
		payload, err := unwrapIntegrityEnvelope(raw, catalogEnvelopeDomain, catalogEnvelopeMagic, ErrCatalogCorrupt)
		return payload, nil, err
	}
	body, err := unwrapIntegrityEnvelope(raw, catalogCommitDomain, catalogCommitMagic, ErrCatalogCorrupt)
	if err != nil || len(body) < 9 {
		return nil, nil, ErrCatalogCorrupt
	}
	revision := binary.LittleEndian.Uint64(body)
	rec, n, err := storeio.DecodeRecoveryRecord(body[8:], catalogJobSector, revision)
	if err != nil || n >= len(body)-8 || rec.Kind != storeio.RecoveryRecordKindPut || rec.Generation != revision || !bytes.Equal(rec.Key, catalogJobKey) || len(rec.Value) < 13 || binary.LittleEndian.Uint64(rec.Value[1:]) != revision {
		return nil, nil, ErrCatalogCorrupt
	}
	return body[8+n:], rec.Value, nil
}
