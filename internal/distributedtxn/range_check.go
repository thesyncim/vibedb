package distributedtxn

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"math/bits"
)

// A range check is the replicated form of one chunk of a read span. A
// single-target apply carries its range checks in the control payload, and
// the participant decides them at the command's apply point, on every
// replica alike, from the replicated relation rows and intent rows alone:
//
//   - no intent of a transaction other than Owner lies in the range, so a
//     pending insert, update or delete inside it is a conflict;
//   - Rows equals the count and sum of (key, value length, value digest)
//     over the range's live rows that Owner does not write, so the range
//     holds exactly the rows the transaction read, with the values it read:
//     an insert, update or delete committed since is a conflict.
//
// Owner's own keys are exempt because its writes replace them whatever they
// held; a write of another transaction to one of them would meet Owner's
// intent or, in a one-phase commit, be ordered before it.
//
// Sums are order independent, so the issuer builds them from unordered
// observations and the participant from one ordered pass. Each element is a
// SHA-256 image under its own domain, added modulo 2^256 with the count kept
// beside it.
type RangeCheck struct {
	Relation uint16
	// After is the exclusive lower bound; empty starts at the first key.
	After []byte
	// Through is the inclusive upper bound; empty runs past the last key.
	Through []byte
	// Owner is the transaction whose own intents and writes the check
	// exempts: the staged target of a two-phase commit, or the command's own
	// identity for a one-phase commit.
	Owner ID
	Rows  RangeSum
}

// RangeSum is a multiset digest: an element count and the sum of the
// elements' SHA-256 images modulo 2^256, little endian.
type RangeSum struct {
	Count uint64
	Sum   [32]byte
}

const (
	// MaxRangeCheckKeyBytes bounds one range bound, the relation key bound.
	MaxRangeCheckKeyBytes = 256
	rangeCheckFixedBytes  = 2 + 1 + 2 + 2 + 16 + 8 + 32
	// MaxRangeCheckPayloadBytes is the control payload a single-target
	// apply can always give its range checks: the transaction control body
	// bound less the fixed header, a full intent-scope set and the
	// checksum. A payload holds any number of checks up to it; a larger
	// set validates as a sequence of commands.
	MaxRangeCheckPayloadBytes = MaxReplicatedCommandBytes - replicatedCommandHeaderBytes -
		MaxIntentScopes*8 - replicatedCommandChecksumBytes
	// MaxRangeCheckBytes is the largest encoding of one check.
	MaxRangeCheckBytes = rangeCheckFixedBytes + 2*MaxRangeCheckKeyBytes

	rangeCheckOpenAfter   = 1
	rangeCheckOpenThrough = 2
)

// RangeCheckBytes is the encoded size of c inside a payload.
func RangeCheckBytes(c RangeCheck) int {
	return rangeCheckFixedBytes + len(c.After) + len(c.Through)
}

// RangeCheckCountBytes is the size of the count prefix of n checks.
func RangeCheckCountBytes(n int) int {
	var buf [binary.MaxVarintLen64]byte
	return binary.PutUvarint(buf[:], uint64(n))
}

const rangeRowDomainText = "vibedb/range-check/row\x00"

// AddRow adds the element of row key, of at most MaxRangeCheckKeyBytes
// bytes, holding a value of valueLength bytes with SHA-256 valueDigest.
func (s *RangeSum) AddRow(key []byte, valueLength uint64, valueDigest [32]byte) {
	var buf [len(rangeRowDomainText) + 2 + MaxRangeCheckKeyBytes + 8 + 32]byte
	n := copy(buf[:], rangeRowDomainText)
	binary.LittleEndian.PutUint16(buf[n:], uint16(len(key)))
	n += 2
	n += copy(buf[n:], key)
	binary.LittleEndian.PutUint64(buf[n:], valueLength)
	n += 8
	n += copy(buf[n:], valueDigest[:])
	d := sha256.Sum256(buf[:n])
	s.add(d[:])
}

// Merge adds every element of o.
func (s *RangeSum) Merge(o RangeSum) {
	s.Count += o.Count
	s.addSum(o.Sum[:])
}

func (s *RangeSum) add(element []byte) {
	s.Count++
	s.addSum(element)
}

func (s *RangeSum) addSum(element []byte) {
	var carry uint64
	for i := 0; i < 32; i += 8 {
		var sum uint64
		sum, carry = bits.Add64(binary.LittleEndian.Uint64(s.Sum[i:]), binary.LittleEndian.Uint64(element[i:]), carry)
		binary.LittleEndian.PutUint64(s.Sum[i:], sum)
	}
}

// Contains reports whether key lies in the check's range.
func (c RangeCheck) Contains(key []byte) bool {
	if len(c.After) != 0 && bytes.Compare(key, c.After) <= 0 {
		return false
	}
	return len(c.Through) == 0 || bytes.Compare(key, c.Through) <= 0
}

func rangeCheckValid(c RangeCheck) bool {
	return c.Relation != 0 && !c.Owner.IsZero() &&
		len(c.After) <= MaxRangeCheckKeyBytes && len(c.Through) <= MaxRangeCheckKeyBytes &&
		(len(c.After) == 0 || len(c.Through) == 0 || bytes.Compare(c.After, c.Through) < 0)
}

// AppendRangeChecks appends the canonical payload of checks.
func AppendRangeChecks(dst []byte, checks []RangeCheck) ([]byte, error) {
	if len(checks) == 0 {
		return dst, ErrCorrupt
	}
	dst = binary.AppendUvarint(dst, uint64(len(checks)))
	for _, c := range checks {
		if !rangeCheckValid(c) {
			return dst, ErrCorrupt
		}
		var open byte
		if len(c.After) == 0 {
			open |= rangeCheckOpenAfter
		}
		if len(c.Through) == 0 {
			open |= rangeCheckOpenThrough
		}
		dst = binary.LittleEndian.AppendUint16(dst, c.Relation)
		dst = append(dst, open)
		dst = binary.LittleEndian.AppendUint16(dst, uint16(len(c.After)))
		dst = binary.LittleEndian.AppendUint16(dst, uint16(len(c.Through)))
		dst = append(dst, c.Owner[:]...)
		dst = binary.LittleEndian.AppendUint64(dst, c.Rows.Count)
		dst = append(dst, c.Rows.Sum[:]...)
		dst = append(dst, c.After...)
		dst = append(dst, c.Through...)
	}
	return dst, nil
}

// RangeCheckIterator walks a validated payload without copying it; bounds
// alias the payload.
type RangeCheckIterator struct {
	src  []byte
	left int
	cur  RangeCheck
	err  error
}

// OpenRangeChecks validates payload and returns an iterator over it. The
// count prefix is a canonical (minimal) uvarint.
func OpenRangeChecks(payload []byte) (RangeCheckIterator, error) {
	if len(payload) < 1+rangeCheckFixedBytes || len(payload) > MaxRangeCheckPayloadBytes {
		return RangeCheckIterator{}, ErrCorrupt
	}
	count, size := binary.Uvarint(payload)
	if size <= 0 || count == 0 || size != RangeCheckCountBytes(int(min(count, 1<<62))) ||
		count > uint64(len(payload)-size)/rangeCheckFixedBytes {
		return RangeCheckIterator{}, ErrCorrupt
	}
	n := int(count)
	probe := RangeCheckIterator{src: payload[size:], left: n}
	for probe.Next() {
	}
	if probe.err != nil || probe.left != 0 || len(probe.src) != 0 {
		return RangeCheckIterator{}, ErrCorrupt
	}
	return RangeCheckIterator{src: payload[size:], left: n}, nil
}

// Count is the number of checks left.
func (it *RangeCheckIterator) Count() int { return it.left }

// Next advances to the next check.
func (it *RangeCheckIterator) Next() bool {
	if it.left == 0 || it.err != nil {
		return false
	}
	src := it.src
	if len(src) < rangeCheckFixedBytes {
		it.err = ErrCorrupt
		return false
	}
	var c RangeCheck
	c.Relation = binary.LittleEndian.Uint16(src[0:2])
	open := src[2]
	afterLen := int(binary.LittleEndian.Uint16(src[3:5]))
	throughLen := int(binary.LittleEndian.Uint16(src[5:7]))
	copy(c.Owner[:], src[7:23])
	c.Rows.Count = binary.LittleEndian.Uint64(src[23:31])
	copy(c.Rows.Sum[:], src[31:63])
	src = src[rangeCheckFixedBytes:]
	if open&^(rangeCheckOpenAfter|rangeCheckOpenThrough) != 0 ||
		(open&rangeCheckOpenAfter != 0) != (afterLen == 0) ||
		(open&rangeCheckOpenThrough != 0) != (throughLen == 0) ||
		len(src) < afterLen+throughLen {
		it.err = ErrCorrupt
		return false
	}
	c.After = src[:afterLen:afterLen]
	c.Through = src[afterLen : afterLen+throughLen : afterLen+throughLen]
	if afterLen == 0 {
		c.After = nil
	}
	if throughLen == 0 {
		c.Through = nil
	}
	if !rangeCheckValid(c) {
		it.err = ErrCorrupt
		return false
	}
	it.src = src[afterLen+throughLen:]
	it.left--
	it.cur = c
	return true
}

// Check is the current check.
func (it *RangeCheckIterator) Check() RangeCheck { return it.cur }
