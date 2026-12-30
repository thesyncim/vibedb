package storeio

import (
	"errors"
	"fmt"

	"github.com/thesyncim/vibecodec/primaryleaf"
	"github.com/thesyncim/vibekit/keyhash"
)

// This is the common-page form of the adaptive ordered primary leaf.
// PagePrimaryLeaf is its only durable discriminator. The payload does not carry
// a second magic, version, identity, generation, or class: common framing and
// the selecting PageRef already bind them.
const (
	CommonPrimaryLeafNarrowBytes    = primaryleaf.CommonPrimaryLeafNarrowBytes
	CommonPrimaryLeafWideBytes      = primaryleaf.CommonPrimaryLeafWideBytes
	CommonPrimaryLeafMaxExtentBytes = primaryleaf.CommonPrimaryLeafMaxExtentBytes

	CommonPrimaryLeafNormalSlots = primaryleaf.CommonPrimaryLeafNormalSlots
	CommonPrimaryLeafWideSlots   = primaryleaf.CommonPrimaryLeafWideSlots
	CommonPrimaryLeafMaxKeyBytes = primaryleaf.CommonPrimaryLeafMaxKeyBytes

	// Overflow values carry the complete durable PageRef used by the existing
	// overflow chain.
	CommonPrimaryLeafOverflowBytes = PageRefSize

	CommonPrimaryLeafLeafLogicalIDBase     = primaryleaf.CommonPrimaryLeafLeafLogicalIDBase
	CommonPrimaryLeafLeafLogicalIDLimit    = primaryleaf.CommonPrimaryLeafLeafLogicalIDLimit
	CommonPrimaryLeafFirstDynamicLogicalID = primaryleaf.CommonPrimaryLeafFirstDynamicLogicalID

	commonPrimaryLeafGroupSize    = 16
	commonPrimaryLeafEscapeLength = 127
	commonPrimaryLeafPageKind     = PagePrimaryLeaf
)

var (
	// ErrCommonPrimaryLeafCorrupt reports that a leaf image failed checksum or
	// structural admission and must not be read.
	ErrCommonPrimaryLeafCorrupt = errors.New(
		"vibedb: corrupt common primary leaf",
	)
	// ErrCommonPrimaryLeafNotFound reports that a key is absent from the leaf.
	ErrCommonPrimaryLeafNotFound = errors.New(
		"vibedb: common primary leaf key not found",
	)
	// ErrCommonPrimaryLeafFull reports that the current slot class has no room
	// for another record; the caller must split.
	ErrCommonPrimaryLeafFull = errors.New(
		"vibedb: common primary leaf class is full",
	)
	// ErrCommonPrimaryLeafNeedsWide reports that the rows exceed the narrow
	// budget and must be re-encoded in the wide class.
	ErrCommonPrimaryLeafNeedsWide = errors.New(
		"vibedb: common primary leaf needs wide class",
	)
	// ErrPrimaryLeafStampUnsupported refuses a stamped record in a leaf class
	// that stores no stamps.
	ErrPrimaryLeafStampUnsupported = errors.New("storeio: primary leaf class stores no row stamps")
)

func mapPrimaryLeafErr(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, primaryleaf.ErrCommonPrimaryLeafFull):
		return ErrCommonPrimaryLeafFull
	case errors.Is(err, primaryleaf.ErrCommonPrimaryLeafNeedsWide):
		return ErrCommonPrimaryLeafNeedsWide
	case errors.Is(err, primaryleaf.ErrCommonPrimaryLeafNotFound):
		return ErrCommonPrimaryLeafNotFound
	case errors.Is(err, primaryleaf.ErrCommonPrimaryLeafCorrupt):
		return fmt.Errorf("%w: %v", ErrCommonPrimaryLeafCorrupt, err)
	case errors.Is(err, primaryleaf.ErrPrimaryLeafStampUnsupported):
		return ErrPrimaryLeafStampUnsupported
	case errors.Is(err, primaryleaf.ErrInvalidWrite):
		return fmt.Errorf("%w: %v", ErrInvalidWrite, err)
	default:
		return err
	}
}

// CommonPrimaryLeafClass is the encoded class byte. Production durable primary
// leaves use CommonPrimaryLeafCompact. The other classes remain decodable
// development or internal raw-envelope geometries used by placement and
// structural mutation.
type CommonPrimaryLeafClass = primaryleaf.CommonPrimaryLeafClass

const (
	// CommonPrimaryLeafWide is the succinct raw-envelope geometry used by
	// placement and structural mutation.
	CommonPrimaryLeafWide = primaryleaf.CommonPrimaryLeafWide
	// CommonPrimaryLeafCompact is the production compact-stripe format. It
	// replaces class 5 as the only durable primary-leaf grammar emitted by the
	// current writer.
	CommonPrimaryLeafCompact = primaryleaf.CommonPrimaryLeafCompact
	// CommonPrimaryLeafColumnar is the native "VCSB" typed columnar leaf format.
	CommonPrimaryLeafColumnar = primaryleaf.CommonPrimaryLeafColumnar
)

// CommonPrimaryLeafBounds are the selecting state-root bounds needed
// to admit physical PageRefs embedded in overflow records.
type CommonPrimaryLeafBounds = primaryleaf.CommonPrimaryLeafBounds

// CommonPrimaryLeafHeader is a leaf's stable identity: the store it belongs to,
// the generation that sealed it, and the BucketID it holds.
type CommonPrimaryLeafHeader = primaryleaf.CommonPrimaryLeafHeader

// CommonPrimaryLeafValue has exactly one representation. Inline
// borrows caller/page memory. Overflow is the complete first-page reference.
type CommonPrimaryLeafValue struct {
	Inline   []byte
	Overflow PageRef
}

// IsOverflow reports whether the value is stored out of line, so the caller
// must follow Overflow rather than read Inline.
func (v CommonPrimaryLeafValue) IsOverflow() bool {
	return len(v.Inline) == 0 && v.Overflow.LogicalID != 0
}

// DecodePrimaryOverflowRef decodes the borrowed 32-byte out-of-line value
// descriptor a raw or posting-row scan yields for an overflow record into its
// chain-head PageRef.
func DecodePrimaryOverflowRef(raw []byte) PageRef {
	return fromFramePageRef(primaryleaf.DecodePrimaryOverflowRef(raw))
}

// CommonPrimaryLeafRecord is one key/value together with its stable slot.
type CommonPrimaryLeafRecord struct {
	Slot         uint8
	StampLogical int32
	Key          []byte
	Value        CommonPrimaryLeafValue
	StampWall    int64
}

func toPrimaryLeafRecord(r CommonPrimaryLeafRecord) primaryleaf.CommonPrimaryLeafRecord {
	return primaryleaf.CommonPrimaryLeafRecord{
		Slot:         r.Slot,
		StampLogical: r.StampLogical,
		Key:          r.Key,
		Value: primaryleaf.CommonPrimaryLeafValue{
			Inline:   r.Value.Inline,
			Overflow: toFramePageRef(r.Value.Overflow),
		},
		StampWall: r.StampWall,
	}
}

// Stamp returns the record's row version, zero when unversioned.
func (r *CommonPrimaryLeafRecord) Stamp() RowStamp {
	return RowStamp{Wall: r.StampWall, Logical: r.StampLogical}
}

// SetStamp sets the record's row version.
func (r *CommonPrimaryLeafRecord) SetStamp(stamp RowStamp) {
	r.StampWall, r.StampLogical = stamp.Wall, stamp.Logical
}

// RowStamp is the version of one stored row: the hybrid-logical commit clock
// of the replicated entry that last wrote it.
type RowStamp = primaryleaf.RowStamp

// stampedPrimaryRecords reports whether any record carries a stamp.
func stampedPrimaryRecords(records []CommonPrimaryLeafRecord) bool {
	for i := range records {
		if records[i].StampWall != 0 || records[i].StampLogical != 0 {
			return true
		}
	}
	return false
}

// CommonPrimaryLeafRow is one key/value pair yielded by iteration, without the
// stable slot readers do not need. Both fields borrow the page image.
type CommonPrimaryLeafRow struct {
	Key   []byte
	Value CommonPrimaryLeafValue
}

// CommonPrimaryLeafStructuralBytes includes common framing and exact
// persistent leaf metadata, but excludes live keys, values, and physical slack.
func CommonPrimaryLeafStructuralBytes(
	class CommonPrimaryLeafClass, live, extent int,
) int {
	return primaryleaf.CommonPrimaryLeafStructuralBytes(class, live, extent)
}

// CommonPrimaryLeafLogicalID derives the collision-free leaf identity
// shared by the tablet router and secondary posting coordinates.
func CommonPrimaryLeafLogicalID(bucket BucketID) (uint64, bool) {
	return primaryleaf.CommonPrimaryLeafLogicalID(bucket)
}

// PlaceCommonPrimaryLeafRecords assigns each record its stable slot for the
// given class and seed, writing the slot back into records in place.
func PlaceCommonPrimaryLeafRecords(
	class CommonPrimaryLeafClass,
	seed [16]byte,
	records []CommonPrimaryLeafRecord,
) error {
	_, err := placeCommonPrimaryPrefix(class, seed, records, false)
	return err
}

func placeCommonPrimaryPrefix(
	class CommonPrimaryLeafClass,
	seed [16]byte,
	records []CommonPrimaryLeafRecord,
	allowPrefix bool,
) (int, error) {
	limit := class.Slots()
	if limit == 0 || seed == ([16]byte{}) || len(records) > limit {
		return 0, fmt.Errorf("%w: placement class/count", ErrInvalidWrite)
	}
	var scratch [CommonPrimaryLeafWideSlots]primaryleaf.CommonPrimaryLeafRecord
	converted := scratch[:len(records)]
	for i := range records {
		converted[i] = toPrimaryLeafRecord(records[i])
	}
	count, err := primaryleaf.PlaceCommonPrimaryPrefix(class, seed, converted, allowPrefix)
	if err != nil {
		return 0, mapPrimaryLeafErr(err)
	}
	for i := range count {
		records[i].Slot = converted[i].Slot
	}
	return count, nil
}

func commonPrimaryLeafGroups(hash uint64) (uint8, uint8) {
	return primaryleaf.LeafGroups(hash)
}

func commonPrimaryLeafCandidate(hash uint64, ordinal int) uint8 {
	return primaryleaf.LeafCandidate(hash, ordinal)
}

func commonPrimaryLeafHash(seed [16]byte, key []byte) uint64 {
	return primaryleaf.LeafHash(seed, key)
}

func commonPrimaryLeafValidateOverflow(
	ref PageRef,
	leafLogicalID, leafGeneration uint64,
	bounds CommonPrimaryLeafBounds,
) bool {
	return primaryleaf.ValidateOverflow(toFramePageRef(ref), leafLogicalID, leafGeneration, bounds)
}

func commonPrimaryLeafValidateExpectedRef(
	ref PageRef,
	bucket BucketID,
	selectingGeneration uint64,
	bounds CommonPrimaryLeafBounds,
) bool {
	return primaryleaf.ValidateExpectedRef(toFramePageRef(ref), bucket, selectingGeneration, bounds)
}

func commonPrimaryLeafOverlaps(dst, src []byte) bool {
	return primaryleaf.BytesOverlap(dst, src)
}

// KeyHashBytes returns the deterministic 64-bit keyed hash of a document key.
// It is SipHash-1-3 with its 128-bit key derived from StoreID. Hashes only
// prune; leaves still verify complete key bytes. It takes []byte because batch
// writers retain keys in byte arenas, and hashing them must not allocate.
func KeyHashBytes(storeID [16]byte, key []byte) uint64 {
	return keyhash.KeyHashBytes(storeID, key)
}
