package buildgate

import "errors"

// FormatEnvelopeVersion identifies the fixed physical envelope layout understood
// by this binary. Unlike feature bits, an envelope mismatch is always fatal to
// mounting or opening the volume.
const FormatEnvelopeVersion = 1

// DiskAccessMode reports the highest access level permitted when a binary opens
// an on-disk volume described by a FeatureManifest.
type DiskAccessMode uint8

const (
	// AccessDenied refuses to open the volume because the envelope, an
	// incompatible feature bit, or a persisted codec is unsupported.
	AccessDenied DiskAccessMode = iota
	// AccessReadOnly allows read-only access when all incompatible features and
	// codecs are known, but at least one read-only-compatible feature bit is
	// unknown to the binary.
	AccessReadOnly
	// AccessReadWrite grants full read and write access.
	AccessReadWrite
)

// String returns a stable label for mode.
func (mode DiskAccessMode) String() string {
	switch mode {
	case AccessDenied:
		return "denied"
	case AccessReadOnly:
		return "read-only"
	case AccessReadWrite:
		return "read-write"
	default:
		return "unknown"
	}
}

// CodecMask is a 64-bit bitmap identifying column/stripe encoding codecs
// supported by a binary or present in persisted storage.
type CodecMask uint64

const (
	// CodecRaw marks uncompressed raw values.
	CodecRaw CodecMask = 1 << iota
	// CodecBitPacked marks fixed-width bit-packed integer streams.
	CodecBitPacked
	// CodecFOR marks frame-of-reference integer encoding.
	CodecFOR
	// CodecZigZag marks zigzag-encoded signed integers.
	CodecZigZag
	// CodecDict marks dictionary encoding.
	CodecDict
	// CodecFSST marks Fast Static Symbol Table string compression.
	CodecFSST
	// CodecALP marks Adaptive Lossless floating-point compression.
	CodecALP
	// CodecRLE marks run-length encoding.
	CodecRLE
	// CodecByteSlice marks byte-slice encoded strings or binaries.
	CodecByteSlice
	// CodecStrView16 marks 16-byte inline/out-of-line string view encoding.
	CodecStrView16
	// CodecBtrBlocksTree marks BtrBlocks-style cascading codec trees.
	CodecBtrBlocksTree

	// AllKnownCodecs is the union of all codec bits defined by this package.
	AllKnownCodecs = CodecRaw |
		CodecBitPacked |
		CodecFOR |
		CodecZigZag |
		CodecDict |
		CodecFSST |
		CodecALP |
		CodecRLE |
		CodecByteSlice |
		CodecStrView16 |
		CodecBtrBlocksTree
)

// HasAll reports whether mask contains every bit set in required.
func (mask CodecMask) HasAll(required CodecMask) bool {
	return required&^mask == 0
}

// Missing returns the codec bits set in required that are absent from mask.
func (mask CodecMask) Missing(required CodecMask) CodecMask {
	return required &^ mask
}

// With returns a copy of mask with all bits in codec set.
func (mask CodecMask) With(codec CodecMask) CodecMask {
	return mask | codec
}

var (
	// ErrEnvelopeVersion is returned when binary and disk envelope versions differ.
	ErrEnvelopeVersion = errors.New("buildgate: incompatible format envelope version")
	// ErrUnsupportedIncompatFeature is returned when disk requires an
	// incompatible feature bit absent from the binary.
	ErrUnsupportedIncompatFeature = errors.New("buildgate: unsupported incompatible feature")
	// ErrUnsupportedCodec is returned when disk uses a codec bit absent from
	// the binary.
	ErrUnsupportedCodec = errors.New("buildgate: unsupported codec")
)

// FeatureManifest describes the format envelope, tiered feature bitsets, and
// codec bitmask for either a running binary (what it supports) or an on-disk
// volume (what it uses or requires).
//
// Compat bits may be safely ignored by older binaries without limiting access.
// Unknown ROCompat bits downgrade access to read-only. Unknown Incompat or
// Codecs bits deny access outright.
type FeatureManifest struct {
	EnvelopeVersion uint16
	Compat          CapabilitySet
	ROCompat        CapabilitySet
	Incompat        CapabilitySet
	Codecs          CodecMask
}

// CheckDiskAccess evaluates whether binary may open disk under the
// Compat / RO-Compat / Incompat / Codecs feature-bit evolution model.
//
// Precedence is strict:
//  1. Envelope mismatch -> AccessDenied, ErrEnvelopeVersion.
//  2. Unsupported Incompat bit -> AccessDenied, ErrUnsupportedIncompatFeature.
//  3. Unsupported Codecs bit -> AccessDenied, ErrUnsupportedCodec.
//  4. Unsupported ROCompat bit -> AccessReadOnly, nil.
//  5. Otherwise -> AccessReadWrite, nil.
func CheckDiskAccess(binary, disk FeatureManifest) (DiskAccessMode, error) {
	if binary.EnvelopeVersion != disk.EnvelopeVersion {
		return AccessDenied, ErrEnvelopeVersion
	}
	if !binary.Incompat.HasAll(disk.Incompat) {
		return AccessDenied, ErrUnsupportedIncompatFeature
	}
	if !binary.Codecs.HasAll(disk.Codecs) {
		return AccessDenied, ErrUnsupportedCodec
	}
	if !binary.ROCompat.HasAll(disk.ROCompat) {
		return AccessReadOnly, nil
	}
	return AccessReadWrite, nil
}

// CanReadWriteStripeCodec reports whether every codec bit set in stripeCodec
// is supported by binaryCodecMask. It works for both single codec bits and
// composite per-stripe masks.
func CanReadWriteStripeCodec(binaryCodecMask, stripeCodec uint64) bool {
	return stripeCodec&^binaryCodecMask == 0
}

// ClusterCommonProvided returns the intersection of Provided capabilities across
// all peers. It returns the empty set when peers is empty.
func ClusterCommonProvided(peers []Profile) CapabilitySet {
	if len(peers) == 0 {
		return CapabilitySet{}
	}
	common := peers[0].Provided
	var empty CapabilitySet
	for i := 1; i < len(peers); i++ {
		common = common.Intersect(peers[i].Provided)
		if common == empty {
			return empty
		}
	}
	return common
}

// CanActivateFeature reports whether every peer in a non-empty cluster provides
// feat, enabling the second step of a two-step rolling cluster upgrade.
func CanActivateFeature(peers []Profile, feat Capability) bool {
	if len(peers) == 0 || feat >= CapabilityCount {
		return false
	}
	for i := range peers {
		if !peers[i].Provided.Has(feat) {
			return false
		}
	}
	return true
}

// NextActivatableFeatures returns all capabilities provided by every peer in
// peers that are not yet marked in active.
func NextActivatableFeatures(peers []Profile, active CapabilitySet) CapabilitySet {
	common := ClusterCommonProvided(peers)
	var next CapabilitySet
	for i := range next {
		next[i] = common[i] &^ active[i]
	}
	return next
}
