package storeio

import (
	"errors"

	"github.com/thesyncim/vibecodec/vxp1"
	"github.com/thesyncim/vibekit/crc32c"
)

const (
	PrimaryExactPackMaxDecodedBytes = vxp1.MaxDecodedBytes
	PrimaryExactPackHeaderBytes     = vxp1.HeaderBytes
	PrimaryExactPackMemberBytes     = vxp1.MemberBytes
	PrimaryExactPackEnvelopeBytes   = vxp1.EnvelopeBytes
	PrimaryExactPackMaxPayloadBytes = vxp1.MaxPayloadBytes
	PrimaryExactPackMaxMembers      = vxp1.MaxMembers
	primaryExactPackMagic           = vxp1.Magic
	primaryExactPackVersion         = vxp1.Version
	primaryExactPackRaw             = vxp1.CodecRaw
	primaryExactPackLZ4             = vxp1.CodecLZ4
)

var (
	ErrPrimaryExactPackBounds  = errors.New("storeio: primary exact pack bounds")
	ErrPrimaryExactPackCorrupt = errors.New("storeio: corrupt primary exact pack")
	ErrPrimaryExactPackIndex   = errors.New("storeio: primary exact pack index mismatch")
	primaryExactPackCRCTable   = crc32c.Table
)

func mapVXP1Err(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, vxp1.ErrBounds):
		return ErrPrimaryExactPackBounds
	case errors.Is(err, vxp1.ErrCorrupt):
		return ErrPrimaryExactPackCorrupt
	case errors.Is(err, vxp1.ErrIndex):
		return ErrPrimaryExactPackIndex
	default:
		return err
	}
}

type PrimaryExactPackMember = vxp1.Member

// PrimaryExactPackEncoder builds a page-enveloped pack bounded to 64 KiB,
// backed by github.com/thesyncim/vibecodec/vxp1.Encoder.
type PrimaryExactPackEncoder struct {
	inner vxp1.Encoder
}

func (e *PrimaryExactPackEncoder) Prepare(memberCapacity, leafCapacity int) error {
	if e == nil {
		return ErrPrimaryExactPackBounds
	}
	return mapVXP1Err(e.inner.Prepare(memberCapacity, leafCapacity))
}

func (e *PrimaryExactPackEncoder) Reset() {
	if e != nil {
		e.inner.Reset()
	}
}

// PrimaryExactPackHasRoom reports whether a pack of members leaves with used
// bytes takes another one, when all of them may have leafCap bytes.
func PrimaryExactPackHasRoom(members, used, leaf, leafCap int) bool {
	return vxp1.HasRoom(members, used, leaf, leafCap)
}

func (e *PrimaryExactPackEncoder) Append(indexID uint32, leaf []byte) error {
	if e == nil {
		return ErrPrimaryExactPackBounds
	}
	return mapVXP1Err(e.inner.Append(indexID, leaf))
}

// Encode appends a complete payload.
func (e *PrimaryExactPackEncoder) Encode(dst []byte, physicalQuantum int) ([]byte, error) {
	if e == nil {
		return dst, ErrPrimaryExactPackBounds
	}
	out, err := e.inner.Encode(dst, physicalQuantum)
	return out, mapVXP1Err(err)
}

// EncodeRaw appends the canonical raw representation without running LZ4.
func (e *PrimaryExactPackEncoder) EncodeRaw(dst []byte, physicalQuantum int) ([]byte, error) {
	if e == nil {
		return dst, ErrPrimaryExactPackBounds
	}
	out, err := e.inner.EncodeRaw(dst, physicalQuantum)
	return out, mapVXP1Err(err)
}

func validPrimaryExactPackFraming(pack []byte) bool {
	return vxp1.ValidFraming(pack)
}

func primaryExactPackRoundUp(n, q int) (int, bool) {
	return vxp1.RoundUp(n, q)
}

// PrimaryExactPackDecoder opens a raw body by borrowing src or decodes an LZ4
// body once into its prepared workspace, backed by vibecodec/vxp1.Decoder.
type PrimaryExactPackDecoder struct {
	inner vxp1.Decoder
}

func (d *PrimaryExactPackDecoder) Prepare(decodedBodyCapacity int) error {
	if d == nil {
		return ErrPrimaryExactPackBounds
	}
	return mapVXP1Err(d.inner.Prepare(decodedBodyCapacity))
}

func (d *PrimaryExactPackDecoder) Reset() {
	if d != nil {
		d.inner.Reset()
	}
}

func (d *PrimaryExactPackDecoder) Open(src []byte) error {
	if d == nil {
		return ErrPrimaryExactPackBounds
	}
	return mapVXP1Err(d.inner.Open(src))
}

func (d *PrimaryExactPackDecoder) MemberCount() int {
	if d == nil {
		return 0
	}
	return d.inner.MemberCount()
}

func (d *PrimaryExactPackDecoder) MemberIndexID(ordinal int) (uint32, error) {
	if d == nil {
		return 0, ErrPrimaryExactPackBounds
	}
	id, err := d.inner.MemberIndexID(ordinal)
	return id, mapVXP1Err(err)
}

func (d *PrimaryExactPackDecoder) Member(ordinal int, expectedIndexID uint32) ([]byte, error) {
	if d == nil {
		return nil, ErrPrimaryExactPackBounds
	}
	m, err := d.inner.Member(ordinal, expectedIndexID)
	return m, mapVXP1Err(err)
}

func (d *PrimaryExactPackDecoder) Codec() string {
	if d == nil {
		return ""
	}
	return d.inner.Codec()
}
