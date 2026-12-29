package distributedtxn

import (
	"crypto/sha256"
	"encoding/binary"
	"unicode/utf8"
)

// ManifestSegmentSequence is a validated, borrowed, zero-overhead concatenation
// of canonical VTM1 pages. Its byte slice and every iterator page are capacity
// clamped aliases of the input.
type ManifestSegmentSequence struct {
	raw         []byte
	count       uint8
	firstIndex  uint32
	firstTarget uint64
	targetCount uint64
	chain       Digest
}

func (s ManifestSegmentSequence) Bytes() []byte {
	return s.raw[:len(s.raw):len(s.raw)]
}
func (s ManifestSegmentSequence) Count() int           { return int(s.count) }
func (s ManifestSegmentSequence) FirstIndex() uint32   { return s.firstIndex }
func (s ManifestSegmentSequence) FirstTarget() uint64  { return s.firstTarget }
func (s ManifestSegmentSequence) TargetCount() uint64  { return s.targetCount }
func (s ManifestSegmentSequence) EncodedBytes() uint64 { return uint64(len(s.raw)) }

// ManifestSegmentIterator walks an already validated sequence without
// revalidating or allocating.
type ManifestSegmentIterator struct {
	raw     []byte
	cursor  int
	current ManifestSegment
}

func (s ManifestSegmentSequence) Iterator() ManifestSegmentIterator {
	return ManifestSegmentIterator{raw: s.raw}
}

func (i *ManifestSegmentIterator) Next() bool {
	if !i.nextRaw() {
		return false
	}
	i.current.Digest = sha256.Sum256(i.current.Raw)
	return true
}

func (i *ManifestSegmentIterator) nextRaw() bool {
	if i.cursor == len(i.raw) {
		i.current = ManifestSegment{}
		return false
	}
	raw := i.raw[i.cursor:]
	total := manifestSegmentHeaderBytes + int(binary.LittleEndian.Uint32(raw[24:28])) + 4
	page := raw[:total:total]
	i.current = ManifestSegment{
		Index:       binary.LittleEndian.Uint32(page[8:12]),
		FirstTarget: binary.LittleEndian.Uint64(page[16:24]),
		TargetCount: binary.LittleEndian.Uint32(page[12:16]),
		Raw:         page,
	}
	i.cursor += total
	return true
}

func (i *ManifestSegmentIterator) Segment() ManifestSegment { return i.current }

// OpenManifestSegmentSequence validates one direct sequence of one through
// fifteen self-delimiting VTM1 pages. Page ordinals, target ordinals, and
// identities are strictly increasing across page boundaries.
func OpenManifestSegmentSequence(raw []byte) (ManifestSegmentSequence, error) {
	if len(raw) == 0 || len(raw) > MaxManifestSegmentSequenceBytes {
		if len(raw) > MaxManifestSegmentSequenceBytes {
			return ManifestSegmentSequence{}, ErrTooLarge
		}
		return ManifestSegmentSequence{}, ErrCorrupt
	}
	sequence := ManifestSegmentSequence{raw: raw[:len(raw):len(raw)]}
	cursor := 0
	var nextIndex uint32
	var nextTarget uint64
	var prior manifestSegmentSummary
	for cursor < len(raw) {
		if sequence.count == MaxManifestSegmentsPerCommand ||
			len(raw)-cursor < manifestSegmentHeaderBytes+manifestEntryFixedBytes+4 {
			return ManifestSegmentSequence{}, ErrCorrupt
		}
		payloadBytes := uint64(binary.LittleEndian.Uint32(raw[cursor+24 : cursor+28]))
		total := uint64(manifestSegmentHeaderBytes+4) + payloadBytes
		if total > ManifestSegmentBytes || total > uint64(len(raw)-cursor) {
			return ManifestSegmentSequence{}, ErrCorrupt
		}
		page := raw[cursor : cursor+int(total) : cursor+int(total)]
		summary, ok := openCanonicalManifestSegment(page)
		if !ok {
			return ManifestSegmentSequence{}, ErrCorrupt
		}
		if sequence.count == 0 {
			sequence.firstIndex = summary.index
			sequence.firstTarget = summary.firstTarget
			nextIndex, nextTarget = summary.index, summary.firstTarget
		} else if compareIdentityBytes(
			prior.lastDistribution[:prior.lastDistributionLength],
			prior.lastShard[:prior.lastShardLength],
			summary.firstDistribution[:summary.firstDistributionLength],
			summary.firstShard[:summary.firstShardLength],
		) >= 0 {
			return ManifestSegmentSequence{}, ErrCorrupt
		}
		if summary.index != nextIndex || summary.index == ^uint32(0) ||
			summary.firstTarget != nextTarget ||
			uint64(summary.targetCount) > ^uint64(0)-nextTarget {
			return ManifestSegmentSequence{}, ErrCorrupt
		}
		nextIndex++
		nextTarget += uint64(summary.targetCount)
		sequence.targetCount += uint64(summary.targetCount)
		sequence.chain = appendManifestChain(sequence.chain, summary.index, summary.digest)
		sequence.count++
		prior = summary
		cursor += int(total)
	}
	if cursor != len(raw) || sequence.count == 0 {
		return ManifestSegmentSequence{}, ErrCorrupt
	}
	return sequence, nil
}

// ManifestSegmentSequenceFollows validates previous as one complete canonical
// VTM1 page and requires its final target identity to sort strictly before
// the first identity in next. The already-opened sequence remains borrowed and
// is inspected without decoding an identity arena or allocating.
func ManifestSegmentSequenceFollows(previous []byte, next ManifestSegmentSequence) error {
	prior, ok := openCanonicalManifestSegment(previous)
	if !ok || len(next.raw) < manifestSegmentHeaderBytes+manifestEntryFixedBytes+4 ||
		next.count == 0 {
		return ErrCorrupt
	}
	payloadBytes := uint64(binary.LittleEndian.Uint32(next.raw[24:28]))
	total := uint64(manifestSegmentHeaderBytes+4) + payloadBytes
	if total > ManifestSegmentBytes || total > uint64(len(next.raw)) {
		return ErrCorrupt
	}
	first, ok := openCanonicalManifestSegment(next.raw[:int(total):int(total)])
	if !ok || compareIdentityBytes(
		prior.lastDistribution[:prior.lastDistributionLength],
		prior.lastShard[:prior.lastShardLength],
		first.firstDistribution[:first.firstDistributionLength],
		first.firstShard[:first.firstShardLength],
	) >= 0 {
		return ErrCorrupt
	}
	return nil
}

// openReplicatedManifestStartRecord splits and validates VTCM plus its
// initial VTM1 sequence while returning the already-decoded coordinator record
// so callers do not decode and re-checksum the header twice.
func openReplicatedManifestStartRecord(payload []byte) (
	coordinator []byte,
	record ManifestCoordinatorRecord,
	segments ManifestSegmentSequence,
	err error,
) {
	if len(payload) <= ReplicatedManifestCoordinatorRecordBytes {
		return nil, ManifestCoordinatorRecord{}, ManifestSegmentSequence{}, ErrCorrupt
	}
	coordinatorEnd := ReplicatedManifestCoordinatorRecordBytes
	coordinator = payload[:coordinatorEnd:coordinatorEnd]
	segmentBytes := payload[coordinatorEnd:len(payload):len(payload)]
	record, openErr := OpenManifestCoordinator(coordinator)
	if openErr != nil {
		return nil, ManifestCoordinatorRecord{}, ManifestSegmentSequence{}, ErrCorrupt
	}
	segments, openErr = OpenManifestSegmentSequence(segmentBytes)
	if openErr != nil || segments.FirstIndex() != 0 || segments.FirstTarget() != 0 {
		return nil, ManifestCoordinatorRecord{}, ManifestSegmentSequence{}, ErrCorrupt
	}
	descriptor := record.Manifest
	if segments.TargetCount() > descriptor.TargetCount ||
		segments.EncodedBytes() > descriptor.EncodedBytes {
		return nil, ManifestCoordinatorRecord{}, ManifestSegmentSequence{}, ErrCorrupt
	}
	if uint32(segments.Count()) == descriptor.SegmentCount {
		got := ManifestDescriptor{
			TargetCount:  segments.TargetCount(),
			EncodedBytes: segments.EncodedBytes(), SegmentCount: uint32(segments.Count()),
		}
		got.Root = finishManifestRoot(segments.chain, got)
		if got != descriptor {
			return nil, ManifestCoordinatorRecord{}, ManifestSegmentSequence{}, ErrCorrupt
		}
	} else if segments.TargetCount() >= descriptor.TargetCount ||
		segments.EncodedBytes() >= descriptor.EncodedBytes {
		return nil, ManifestCoordinatorRecord{}, ManifestSegmentSequence{}, ErrCorrupt
	}
	return coordinator, record, segments, nil
}

// OpenReplicatedManifestStart splits and validates the atomic VTCM plus its
// maximally packed initial VTM1 sequence. Both views borrow the payload.
func OpenReplicatedManifestStart(payload []byte) (
	coordinator []byte,
	segments ManifestSegmentSequence,
	err error,
) {
	coordinator, _, segments, err = openReplicatedManifestStartRecord(payload)
	return coordinator, segments, err
}

// ReplicatedCoordinatorBindsTarget validates an inline or segmented
// coordinator creation payload and exact-matches one target ordinal
// without allocating. For a segmented coordinator, present is false when the
// requested ordinal is valid for the descriptor but lies after the initial
// packed pages and must be checked when its durable page arrives.
func openInlineCoordinatorCanonical(payload []byte, scratch []TransactionTargetRef) (CoordinatorRecord, error) {
	record, err := OpenCoordinatorInto(payload, scratch)
	if err != nil || !canonicalCoordinatorBytes(payload) {
		return CoordinatorRecord{}, ErrCorrupt
	}
	return record, nil
}

func ReplicatedCoordinatorBindsTarget(
	payload []byte,
	ordinal uint64,
	want TransactionTargetRef) (present bool, matches bool, err error) {
	if len(payload) < 4 {
		return false, false, ErrCorrupt
	}
	if equal4(payload[:4], coordinatorMagic) {
		var scratch [MaxInlineTargets]TransactionTargetRef
		record, openErr := openInlineCoordinatorCanonical(payload, scratch[:])
		if openErr != nil {
			return false, false, ErrCorrupt
		}
		if ordinal >= uint64(len(record.Targets)) {
			return false, false, ErrCorrupt
		}
		return true, record.Targets[ordinal].coveredBy(want), nil
	}
	if !equal4(payload[:4], manifestCoordinatorMagic) {
		return false, false, ErrCorrupt
	}
	_, record, segments, openErr := openReplicatedManifestStartRecord(payload)
	if openErr != nil {
		return false, false, openErr
	}
	if ordinal >= record.Manifest.TargetCount {
		return false, false, ErrCorrupt
	}
	iterator := segments.Iterator()
	for iterator.nextRaw() {
		page := iterator.Segment()
		if ordinal < page.FirstTarget ||
			ordinal >= page.FirstTarget+uint64(page.TargetCount) {
			continue
		}
		return ManifestSegmentMatchesTarget(page.Raw, ordinal, want)
	}
	return false, false, nil
}

type manifestSegmentSummary struct {
	index       uint32
	firstTarget uint64
	targetCount uint32
	digest      Digest

	firstDistribution       [MaxShardIdentityBytes]byte
	firstShard              [MaxShardIdentityBytes]byte
	firstDistributionLength int
	firstShardLength        int
	lastDistribution        [MaxShardIdentityBytes]byte
	lastShard               [MaxShardIdentityBytes]byte
	lastDistributionLength  int
	lastShardLength         int
}

type manifestTargetMatch struct {
	ordinal uint64
	want    TransactionTargetRef
	exact   bool
	found   bool
	matched bool
}

func openCanonicalManifestSegment(raw []byte) (manifestSegmentSummary, bool) {
	return inspectCanonicalManifestSegment(raw, nil, true)
}

// coveredBy reports that the coordinator group's own serving route
// (want) is the route recorded for its target in the manifest, or the same
// target after topology steps moved its ownership or routing forward: same
// identity, allocation, mutations and state, and no generation lower. The
// authority witness is compared only when neither generation moved, since a
// step changes it. A wave staged before an ownership step on the coordinator
// group is proposed later under the group's newer fences with its manifest
// unchanged; the envelope's binding check already proves those fences
// current.
func (recorded TransactionTargetRef) coveredBy(want TransactionTargetRef) bool {
	if compareTargetIdentity(recorded, want) != 0 ||
		recorded.AllocationGeneration != want.AllocationGeneration ||
		recorded.MutationDigest != want.MutationDigest || recorded.State != want.State ||
		want.RoutingVersion < recorded.RoutingVersion || want.OwnershipEpoch < recorded.OwnershipEpoch {
		return false
	}
	if want.RoutingVersion == recorded.RoutingVersion && want.OwnershipEpoch == recorded.OwnershipEpoch {
		return want.AuthorityWitness == recorded.AuthorityWitness
	}
	return true
}

// ManifestSegmentMatchesTarget validates a complete VTM1 page and exact-
// matches one absolute target ordinal without a decoded-page arena.
// present distinguishes an ordinal outside the page from a mismatch.
func ManifestSegmentMatchesTarget(
	raw []byte,
	ordinal uint64,
	want TransactionTargetRef) (present bool, matches bool, err error) {
	match := manifestTargetMatch{ordinal: ordinal, want: want, exact: true}
	if _, ok := inspectCanonicalManifestSegment(raw, &match, false); !ok {
		return false, false, ErrCorrupt
	}
	return match.found, match.matched, nil
}

// manifestSegmentMatchesDigestOnly inspects an already validated canonical VTM1
// page to verify that ordinal carries mutationDigest without rehashing or
// revalidating UTF-8 and CRC32C.
func manifestSegmentMatchesDigestOnly(raw []byte, ordinal uint64, want Digest) bool {
	if len(raw) < manifestSegmentHeaderBytes+manifestEntryFixedBytes+4 {
		return false
	}
	first := binary.LittleEndian.Uint64(raw[16:24])
	count := uint64(binary.LittleEndian.Uint32(raw[12:16]))
	if ordinal < first || ordinal >= first+count {
		return false
	}
	target := int(ordinal - first)
	cursor, end := manifestSegmentHeaderBytes, len(raw)-4
	for i := 0; i <= target; i++ {
		if end-cursor < manifestEntryFixedBytes {
			return false
		}
		entry := raw[cursor:]
		if i == target {
			var got Digest
			copy(got[:], entry[32:64])
			return got == want
		}
		cursor += manifestEntryFixedBytes + int(entry[1]) + int(entry[3])
		if cursor > end {
			return false
		}
	}
	return false
}

func inspectCanonicalManifestSegment(
	raw []byte,
	match *manifestTargetMatch,
	computeDigest bool,
) (manifestSegmentSummary, bool) {
	summary, _, err := walkCanonicalManifestSegment(raw, nil, nil, match, computeDigest)
	if err != nil {
		return manifestSegmentSummary{}, false
	}
	return summary, true
}

func walkCanonicalManifestSegment(
	raw []byte,
	scratch []TransactionTargetRef, identities []byte,
	match *manifestTargetMatch,
	computeDigest bool,
) (manifestSegmentSummary, []TransactionTargetRef, error) {
	var summary manifestSegmentSummary
	if len(raw) < manifestSegmentHeaderBytes+manifestEntryFixedBytes+4 ||
		len(raw) > ManifestSegmentBytes || !equal4(raw[:4], manifestSegmentMagic) ||
		raw[4] != FormatVersion || raw[5] != 0 || raw[6] != 0 || raw[7] != 0 ||
		!checksumOK(raw) {
		return manifestSegmentSummary{}, nil, ErrCorrupt
	}
	summary.index = binary.LittleEndian.Uint32(raw[8:12])
	summary.firstTarget = binary.LittleEndian.Uint64(raw[16:24])
	count := int(binary.LittleEndian.Uint32(raw[12:16]))
	summary.targetCount = uint32(count)
	payloadBytes := int(binary.LittleEndian.Uint32(raw[24:28]))
	if count <= 0 || count > MaxManifestPageTargets ||
		uint64(count) > ^uint64(0)-summary.firstTarget ||
		binary.LittleEndian.Uint32(raw[28:32]) != 0 ||
		manifestSegmentHeaderBytes+payloadBytes+4 != len(raw) {
		return manifestSegmentSummary{}, nil, ErrCorrupt
	}
	var targets []TransactionTargetRef
	if scratch != nil {
		if count > cap(scratch) {
			return manifestSegmentSummary{}, nil, ErrCorrupt
		}
		targets = scratch[:count]
		clear(targets)
	}
	cursor, end := manifestSegmentHeaderBytes, len(raw)-4
	identityCursor := 0
	var distBuf, shardBuf [MaxShardIdentityBytes]byte
	var priorDist, priorShard []byte
	priorDistLen, priorShardLen := 0, 0
	distASCII, shardASCII := false, false
	for i := 0; i < count; i++ {
		if end-cursor < manifestEntryFixedBytes {
			return manifestSegmentSummary{}, nil, ErrCorrupt
		}
		var pd, ps []byte
		if targets != nil {
			pd, ps = priorDist, priorShard
		} else {
			pd, ps = distBuf[:priorDistLen], shardBuf[:priorShardLen]
		}
		entry := raw[cursor:]
		distPrefix, distSuffix := int(entry[0]), int(entry[1])
		shardPrefix, shardSuffix := int(entry[2]), int(entry[3])
		distLen := distPrefix + distSuffix
		shardLen := shardPrefix + shardSuffix
		if entry[5] != 0 || entry[6] != 0 || entry[7] != 0 ||
			(i == 0 && (distPrefix != 0 || shardPrefix != 0)) ||
			distPrefix > len(pd) || shardPrefix > len(ps) ||
			distLen == 0 || distLen > MaxShardIdentityBytes ||
			shardLen == 0 || shardLen > MaxShardIdentityBytes ||
			end-cursor-manifestEntryFixedBytes < distSuffix+shardSuffix ||
			!TargetState(entry[4]).valid() ||
			binary.LittleEndian.Uint64(entry[8:16]) == 0 ||
			binary.LittleEndian.Uint64(entry[16:24]) == 0 ||
			binary.LittleEndian.Uint64(entry[24:32]) == 0 {
			return manifestSegmentSummary{}, nil, ErrCorrupt
		}
		if binary.LittleEndian.Uint64(entry[32:40])|
			binary.LittleEndian.Uint64(entry[40:48])|
			binary.LittleEndian.Uint64(entry[48:56])|
			binary.LittleEndian.Uint64(entry[56:64]) == 0 {
			return manifestSegmentSummary{}, nil, ErrCorrupt
		}
		cursor += manifestEntryFixedBytes
		distSuffixBytes := raw[cursor : cursor+distSuffix]
		cursor += distSuffix
		shardSuffixBytes := raw[cursor : cursor+shardSuffix]
		cursor += shardSuffix
		sameDist := i != 0 && distSuffix == 0 && distPrefix == len(pd)
		if i != 0 {
			// Because the new identity shares buf[:prefix] verbatim with the
			// prior identity, both lexicographic order and prefix maximality
			// depend only on the boundary lengths and the first suffix byte.
			if sameDist {
				order, maximal := comparePrefixShared(ps, shardPrefix, shardSuffixBytes)
				if order >= 0 || !maximal {
					return manifestSegmentSummary{}, nil, ErrCorrupt
				}
			} else {
				order, maximal := comparePrefixShared(pd, distPrefix, distSuffixBytes)
				if order > 0 || !maximal {
					return manifestSegmentSummary{}, nil, ErrCorrupt
				}
				if order == 0 {
					shardOrder, shardMax := comparePrefixShared(ps, shardPrefix, shardSuffixBytes)
					if shardOrder >= 0 || !shardMax {
						return manifestSegmentSummary{}, nil, ErrCorrupt
					}
				} else if shardPrefix < len(ps) && shardSuffix > 0 && ps[shardPrefix] == shardSuffixBytes[0] {
					return manifestSegmentSummary{}, nil, ErrCorrupt
				}
			}
		}
		if targets != nil {
			if len(identities)-identityCursor < distLen+shardLen {
				return manifestSegmentSummary{}, nil, ErrTooLarge
			}
			distStart := identityCursor
			shardStart := distStart + distLen
			curDist := identities[distStart:shardStart]
			curShard := identities[shardStart : shardStart+shardLen]
			copy(curDist, priorDist[:distPrefix])
			copy(curDist[distPrefix:], distSuffixBytes)
			copy(curShard, priorShard[:shardPrefix])
			copy(curShard[shardPrefix:], shardSuffixBytes)
			identityCursor += distLen + shardLen
			if !sameDist {
				if (distPrefix == 0 || distASCII) && isASCIIBytes(distSuffixBytes) {
					distASCII = true
				} else if !utf8.Valid(curDist) {
					return manifestSegmentSummary{}, nil, ErrCorrupt
				} else {
					distASCII = false
				}
			}
			if (shardPrefix == 0 || shardASCII) && isASCIIBytes(shardSuffixBytes) {
				shardASCII = true
			} else if !utf8.Valid(curShard) {
				return manifestSegmentSummary{}, nil, ErrCorrupt
			} else {
				shardASCII = false
			}
			p := &targets[i]
			p.Distribution = curDist
			p.Shard = curShard
			p.State = TargetState(entry[4])
			p.RoutingVersion = binary.LittleEndian.Uint64(entry[8:16])
			p.AllocationGeneration = binary.LittleEndian.Uint64(entry[16:24])
			p.OwnershipEpoch = binary.LittleEndian.Uint64(entry[24:32])
			copy(p.MutationDigest[:], entry[32:64])
			copy(p.AuthorityWitness[:], entry[64:80])
			priorDist, priorShard = curDist, curShard
			continue
		}
		if !sameDist {
			copy(distBuf[distPrefix:distLen], distSuffixBytes)
		}
		copy(shardBuf[shardPrefix:shardLen], shardSuffixBytes)
		if !sameDist {
			if (distPrefix == 0 || distASCII) && isASCIIBytes(distSuffixBytes) {
				distASCII = true
			} else if !utf8.Valid(distBuf[:distLen]) {
				return manifestSegmentSummary{}, nil, ErrCorrupt
			} else {
				distASCII = false
			}
		}
		if (shardPrefix == 0 || shardASCII) && isASCIIBytes(shardSuffixBytes) {
			shardASCII = true
		} else if !utf8.Valid(shardBuf[:shardLen]) {
			return manifestSegmentSummary{}, nil, ErrCorrupt
		} else {
			shardASCII = false
		}
		if i == 0 {
			copy(summary.firstDistribution[:], distBuf[:distLen])
			copy(summary.firstShard[:], shardBuf[:shardLen])
			summary.firstDistributionLength = distLen
			summary.firstShardLength = shardLen
		}
		if match != nil && summary.firstTarget+uint64(i) == match.ordinal {
			match.found = true
			var mutationDigest Digest
			copy(mutationDigest[:], entry[32:64])
			var authorityWitness AuthorityWitness
			copy(authorityWitness[:], entry[64:80])
			current := TransactionTargetRef{
				Distribution: distBuf[:distLen], Shard: shardBuf[:shardLen],
				State:                TargetState(entry[4]),
				RoutingVersion:       binary.LittleEndian.Uint64(entry[8:16]),
				AllocationGeneration: binary.LittleEndian.Uint64(entry[16:24]),
				OwnershipEpoch:       binary.LittleEndian.Uint64(entry[24:32]),
				AuthorityWitness:     authorityWitness,
				MutationDigest:       mutationDigest,
			}
			if match.exact {
				match.matched = current.coveredBy(match.want)
			} else {
				match.matched = current.MutationDigest == match.want.MutationDigest
			}
		}
		priorDistLen, priorShardLen = distLen, shardLen
	}
	if cursor != end {
		return manifestSegmentSummary{}, nil, ErrCorrupt
	}
	if targets == nil {
		copy(summary.lastDistribution[:], distBuf[:priorDistLen])
		copy(summary.lastShard[:], shardBuf[:priorShardLen])
		summary.lastDistributionLength = priorDistLen
		summary.lastShardLength = priorShardLen
	}
	if computeDigest {
		summary.digest = sha256.Sum256(raw)
	}
	return summary, targets, nil
}

// comparePrefixShared compares prior against (prior[:prefix] + suffix) in O(1)
// and reports whether prefix is the maximal common prefix length.
func comparePrefixShared(prior []byte, prefix int, suffix []byte) (order int, maximal bool) {
	if prefix == len(prior) {
		if len(suffix) == 0 {
			return 0, true
		}
		return -1, true
	}
	if len(suffix) == 0 {
		return 1, true
	}
	pb, sb := prior[prefix], suffix[0]
	if pb < sb {
		return -1, true
	}
	if pb > sb {
		return 1, true
	}
	return 0, false
}

// isASCIIBytes reports whether every byte in b is < 0x80 using word-wide checks.
func isASCIIBytes(b []byte) bool {
	i := 0
	for i+8 <= len(b) {
		if binary.LittleEndian.Uint64(b[i:i+8])&0x8080808080808080 != 0 {
			return false
		}
		i += 8
	}
	for ; i < len(b); i++ {
		if b[i]&0x80 != 0 {
			return false
		}
	}
	return true
}
