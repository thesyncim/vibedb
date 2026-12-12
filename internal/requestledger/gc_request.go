package requestledger

import (
	"crypto/sha256"
	"encoding/binary"
)

const (
	MaxAckGCDeleteRows = 256
	// GCRequestBytes is the exact size of every GC request: magic, row budget,
	// reserved zero, byte budget, the expected ack digest, and the checksum.
	GCRequestBytes = 4 + 2 + 2 + 4 + 32 + checksumBytes
)

var (
	gcRequestMagic        = [4]byte{'V', 'R', 'L', 'G'}
	gcRequestDigestDomain = []byte("vibedb/request-ledger/gc-request\x00")
)

// GCRequest is one bounded collection budget against an exact ack. It never
// carries a caller-selected cursor or reclaimed-byte count: those are derived
// from rows.
type GCRequest struct {
	ExpectedAckDigest Digest
	MaxRows           uint16
	MaxBytes          uint32
}

func GCRequestDigest(request GCRequest) Digest {
	const domain = "vibedb/request-ledger/gc-request\x00"
	var framed [len(domain) + 8 + sha256.Size]byte
	at := copy(framed[:], gcRequestDigestDomain)
	binary.LittleEndian.PutUint16(framed[at:at+2], request.MaxRows)
	binary.LittleEndian.PutUint32(framed[at+4:at+8], request.MaxBytes)
	copy(framed[at+8:], request.ExpectedAckDigest[:])
	return Digest(sha256.Sum256(framed[:]))
}

func NewCollectRequest(expectedAck Digest, maxRows uint16, maxBytes uint32) (GCRequest, error) {
	r := GCRequest{ExpectedAckDigest: expectedAck, MaxRows: maxRows, MaxBytes: maxBytes}
	if err := validateGCRequest(r); err != nil {
		return GCRequest{}, err
	}
	return r, nil
}

func AppendGCRequest(dst []byte, request GCRequest) ([]byte, error) {
	if err := validateGCRequest(request); err != nil {
		return dst, err
	}
	start := len(dst)
	var out []byte
	dst, out = growZeroed(dst, GCRequestBytes-checksumBytes, GCRequestBytes)
	copy(out[:4], gcRequestMagic[:])
	binary.LittleEndian.PutUint16(out[4:6], request.MaxRows)
	binary.LittleEndian.PutUint32(out[8:12], request.MaxBytes)
	putDigest(out[12:44], request.ExpectedAckDigest)
	return appendChecksum(dst, start), nil
}

func OpenGCRequest(raw []byte) (GCRequest, error) {
	if len(raw) != GCRequestBytes || !magicOK(raw, gcRequestMagic) || !zeroBytes(raw[6:8]) ||
		!checksumOK(raw) {
		return GCRequest{}, ErrCorrupt
	}
	request := GCRequest{
		MaxRows:           binary.LittleEndian.Uint16(raw[4:6]),
		MaxBytes:          binary.LittleEndian.Uint32(raw[8:12]),
		ExpectedAckDigest: readDigest(raw[12:44]),
	}
	if err := validateGCRequest(request); err != nil {
		return GCRequest{}, ErrCorrupt
	}
	return request, nil
}

func validateGCRequest(request GCRequest) error {
	if !nonzeroDigest(request.ExpectedAckDigest) || request.MaxRows == 0 ||
		request.MaxRows > MaxAckGCDeleteRows || request.MaxBytes == 0 {
		return ErrCorrupt
	}
	return nil
}
