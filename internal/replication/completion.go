package replication

import (
	"crypto/sha256"
	"encoding/binary"
)

var completionMagic = [8]byte{'V', 'D', 'B', 'C', 'M', 'P', 0, 0}

var completionResultDomain = []byte("vibedb/replication/completion-result\x00")

// Completion is the exact retained outcome of one retryable command. The
// origin lineage remains attached when completion state moves to another range.
// ResultFormat is an application-owned, nonzero payload format identifier.
type Completion struct {
	ClusterID             ID128
	ClusterIncarnation    ID128
	TopologyRecoveryEpoch uint64

	Distribution           string
	Shard                  string
	AllocationGeneration   uint64
	ShardIncarnation       ID128
	GroupID                ID128
	ReplicaSetVersion      uint64
	ActivePolicyGeneration uint64
	ProtectionEpoch        uint64
	RoutingVersion         uint64
	RouteGeneration        uint64

	Tenant          []byte
	ClientID        ID128
	ClientEpoch     uint64
	ClientSequence  uint64
	Fingerprint     Digest
	RetryHome       RetryHome
	AppliedSequence uint64

	ResultCode   uint32
	ResultFormat uint16
	Storage      CompletionStorage
	ResultLength uint64
	ResultDigest Digest
	InlineResult []byte
}

// CompletionBytes is the byte-native input to AppendCompletionBytes.
// Distribution, Shard, Tenant, and InlineResult are borrowed for the duration
// of the call and are never retained or modified.
type CompletionBytes struct {
	ClusterID             ID128
	ClusterIncarnation    ID128
	TopologyRecoveryEpoch uint64

	Distribution           []byte
	Shard                  []byte
	AllocationGeneration   uint64
	ShardIncarnation       ID128
	GroupID                ID128
	ReplicaSetVersion      uint64
	ActivePolicyGeneration uint64
	ProtectionEpoch        uint64
	RoutingVersion         uint64
	RouteGeneration        uint64

	Tenant          []byte
	ClientID        ID128
	ClientEpoch     uint64
	ClientSequence  uint64
	Fingerprint     Digest
	RetryHome       RetryHome
	AppliedSequence uint64

	ResultCode   uint32
	ResultFormat uint16
	Storage      CompletionStorage
	ResultLength uint64
	ResultDigest Digest
	InlineResult []byte
}

// CompletionView is a borrowed checksum-, digest-, and semantics-validated
// completion. Tenant, Distribution, Shard, InlineResult, and Bytes alias the
// OpenCompletion input. Copying or retaining the view retains the complete
// bounded input envelope; all borrowed slices are capacity-clamped and
// read-only.
type CompletionView struct {
	ClusterID              ID128
	ClusterIncarnation     ID128
	TopologyRecoveryEpoch  uint64
	Distribution           []byte
	Shard                  []byte
	AllocationGeneration   uint64
	ShardIncarnation       ID128
	GroupID                ID128
	ReplicaSetVersion      uint64
	ActivePolicyGeneration uint64
	ProtectionEpoch        uint64
	RoutingVersion         uint64
	RouteGeneration        uint64

	Tenant          []byte
	ClientID        ID128
	ClientEpoch     uint64
	ClientSequence  uint64
	Fingerprint     Digest
	RetryHome       RetryHome
	AppliedSequence uint64

	ResultCode   uint32
	ResultFormat uint16
	Storage      CompletionStorage
	ResultLength uint64
	ResultDigest Digest
	InlineResult []byte

	raw []byte
}

// Bytes returns the exact validated envelope, borrowing the decoder input.
func (v CompletionView) Bytes() []byte {
	return v.raw[:len(v.raw):len(v.raw)]
}

// CompletionResultDigest computes the domain-separated SHA-256
// digest of one exact application result.
func CompletionResultDigest(
	resultCode uint32,
	resultFormat uint16,
	result []byte,
) Digest {
	return completionResultDigest(resultCode, resultFormat, uint64(len(result)), result)
}

func completionResultDigest(
	resultCode uint32,
	resultFormat uint16,
	resultLength uint64,
	result []byte,
) Digest {
	// Fast stack path for inline results avoids sha256.New() and interface Write dispatch.
	const prefixLen = 37 + 14 // len(completionResultDomain) + metadata
	if len(result) <= 256-prefixLen {
		var buf [256]byte
		pos := copy(buf[:], completionResultDomain)
		binary.LittleEndian.PutUint32(buf[pos:pos+4], resultCode)
		binary.LittleEndian.PutUint16(buf[pos+4:pos+6], resultFormat)
		binary.LittleEndian.PutUint64(buf[pos+6:pos+14], resultLength)
		pos += 14
		pos += copy(buf[pos:], result)
		return sha256.Sum256(buf[:pos])
	}
	var metadata [14]byte
	binary.LittleEndian.PutUint32(metadata[0:4], resultCode)
	binary.LittleEndian.PutUint16(metadata[4:6], resultFormat)
	binary.LittleEndian.PutUint64(metadata[6:14], resultLength)
	var digest Digest
	hasher := sha256.New()
	_, _ = hasher.Write(completionResultDomain[:])
	_, _ = hasher.Write(metadata[:])
	_, _ = hasher.Write(result)
	_ = hasher.Sum(digest[:0])
	return digest
}

// AppendCompletion appends one canonical completion envelope. On validation
// failure dst is unchanged. With sufficient capacity it allocates zero. Input
// slices must not overlap the writable append region in dst's current backing
// array; such aliases are rejected before dst is modified.
func AppendCompletion(dst []byte, completion Completion) ([]byte, error) {
	return appendCompletion(dst, CompletionBytes{
		ClusterID:              completion.ClusterID,
		ClusterIncarnation:     completion.ClusterIncarnation,
		TopologyRecoveryEpoch:  completion.TopologyRecoveryEpoch,
		AllocationGeneration:   completion.AllocationGeneration,
		ShardIncarnation:       completion.ShardIncarnation,
		GroupID:                completion.GroupID,
		ReplicaSetVersion:      completion.ReplicaSetVersion,
		ActivePolicyGeneration: completion.ActivePolicyGeneration,
		ProtectionEpoch:        completion.ProtectionEpoch,
		RoutingVersion:         completion.RoutingVersion,
		RouteGeneration:        completion.RouteGeneration,
		Tenant:                 completion.Tenant,
		ClientID:               completion.ClientID,
		ClientEpoch:            completion.ClientEpoch,
		ClientSequence:         completion.ClientSequence,
		Fingerprint:            completion.Fingerprint,
		RetryHome:              completion.RetryHome,
		AppliedSequence:        completion.AppliedSequence,
		ResultCode:             completion.ResultCode,
		ResultFormat:           completion.ResultFormat,
		Storage:                completion.Storage,
		ResultLength:           completion.ResultLength,
		ResultDigest:           completion.ResultDigest,
		InlineResult:           completion.InlineResult,
	}, completion.Distribution, completion.Shard, true)
}

// AppendCompletionBytes appends one canonical completion envelope from
// borrowed byte-native identities. It has the same validation, wire format,
// alias rejection, and allocation contract as AppendCompletion.
func AppendCompletionBytes(dst []byte, completion CompletionBytes) ([]byte, error) {
	return appendCompletion(dst, completion, "", "", false)
}

func appendCompletion(dst []byte, completion CompletionBytes, distStr, shardStr string, fromStrings bool) ([]byte, error) {
	total, err := measureCompletion(completion, distStr, shardStr, fromStrings)
	if err != nil {
		return dst, err
	}
	if completionOverlapsAppendRegion(dst, total, completion, distStr, shardStr, fromStrings) {
		return dst, semantic("completion input aliases destination append region")
	}
	distLen, shardLen := completionTextLens(completion, distStr, shardStr, fromStrings)
	start := len(dst)
	dst = extendZeroed(dst, total)
	frame := dst[start:]
	copy(frame[0:8], completionMagic[:])
	appendU16(frame, 8, completionCodecFormat)
	frame[10] = byte(completion.Storage)
	appendU16(frame, 12, completionHeaderBytes)
	appendU16(frame, 14, completion.ResultFormat)
	appendU32(frame, 16, uint32(total))
	appendU32(frame, 20, uint32(len(completion.InlineResult)))
	appendU32(frame, 24, completion.ResultCode)
	appendU32(frame, 28, uint32(total-completionHeaderBytes-envelopeChecksumBytes))
	copy(frame[32:48], completion.ClusterID[:])
	copy(frame[48:64], completion.ClusterIncarnation[:])
	appendU64(frame, 64, completion.TopologyRecoveryEpoch)
	copy(frame[72:88], completion.ShardIncarnation[:])
	copy(frame[88:104], completion.GroupID[:])
	appendU64(frame, 104, completion.AllocationGeneration)
	appendU64(frame, 112, completion.ReplicaSetVersion)
	appendU64(frame, 120, completion.ActivePolicyGeneration)
	appendU64(frame, 128, completion.ProtectionEpoch)
	appendU64(frame, 136, completion.RoutingVersion)
	appendU64(frame, 144, completion.RouteGeneration)
	copy(frame[152:168], completion.ClientID[:])
	appendU64(frame, 168, completion.ClientEpoch)
	appendU64(frame, 176, completion.ClientSequence)
	appendU64(frame, 184, completion.AppliedSequence)
	copy(frame[192:224], completion.Fingerprint[:])
	copy(frame[224:256], completion.ResultDigest[:])
	copy(frame[256:264], completion.RetryHome[:])
	appendU64(frame, 264, completion.ResultLength)
	appendU16(frame, 272, uint16(len(completion.Tenant)))
	appendU16(frame, 274, uint16(distLen))
	appendU16(frame, 276, uint16(shardLen))

	cursor := completionHeaderBytes
	cursor += copy(frame[cursor:], completion.Tenant)
	if fromStrings {
		cursor += copy(frame[cursor:], distStr)
		cursor += copy(frame[cursor:], shardStr)
	} else {
		cursor += copy(frame[cursor:], completion.Distribution)
		cursor += copy(frame[cursor:], completion.Shard)
	}
	cursor += copy(frame[cursor:], completion.InlineResult)
	if cursor != total-envelopeChecksumBytes {
		panic("replication: measured completion size diverged during encode")
	}
	sealEnvelope(frame)
	return dst, nil
}

func completionOverlapsAppendRegion(dst []byte, total int, completion CompletionBytes, distStr, shardStr string, fromStrings bool) bool {
	region := writableAppendRegion(dst, total)
	if len(region) == 0 {
		return false
	}
	if fromStrings {
		return byteSlicesOverlap(region, completion.Tenant) ||
			byteSliceStringOverlap(region, distStr) ||
			byteSliceStringOverlap(region, shardStr) ||
			byteSlicesOverlap(region, completion.InlineResult)
	}
	return byteSlicesOverlap(region, completion.Tenant) ||
		byteSlicesOverlap(region, completion.Distribution) ||
		byteSlicesOverlap(region, completion.Shard) ||
		byteSlicesOverlap(region, completion.InlineResult)
}

func completionTextLens(completion CompletionBytes, distStr, shardStr string, fromStrings bool) (int, int) {
	if fromStrings {
		return len(distStr), len(shardStr)
	}
	return len(completion.Distribution), len(completion.Shard)
}

func measureCompletion(completion CompletionBytes, distStr, shardStr string, fromStrings bool) (int, error) {
	if err := validateCompletion(completion, distStr, shardStr, fromStrings); err != nil {
		return 0, err
	}
	distLen, shardLen := completionTextLens(completion, distStr, shardStr, fromStrings)
	total := uint64(completionHeaderBytes + envelopeChecksumBytes)
	for _, size := range [...]int{
		len(completion.Tenant), distLen,
		shardLen, len(completion.InlineResult),
	} {
		var ok bool
		total, ok = checkedAdd(total, uint64(size), MaxCompletionEnvelopeBytes)
		if !ok {
			return 0, ErrEnvelopeTooLarge
		}
	}
	return int(total), nil
}

func validateCompletionFields(
	clusterID, clusterInc, shardInc, groupID, clientID ID128,
	fingerprint, resultDigest Digest,
	topoEpoch, allocGen, rsVer, policyGen, protEpoch, routeVer, routeGen, clientEpoch, clientSeq, appliedSeq uint64,
	resultCode uint32, resultFormat uint16, storage CompletionStorage, resultLength uint64, inlineResult []byte,
	fromDecode bool,
) error {
	if !nonzero128(clusterID) || !nonzero128(clusterInc) ||
		!nonzero128(shardInc) || !nonzero128(groupID) ||
		!nonzero128(clientID) || !nonzeroDigest(fingerprint) ||
		!nonzeroDigest(resultDigest) {
		return semantic("completion contains a zero identity or digest")
	}
	if topoEpoch == 0 || allocGen == 0 || rsVer == 0 || policyGen == 0 ||
		protEpoch == 0 || routeVer == 0 || routeGen == 0 ||
		clientEpoch == 0 || clientSeq == 0 || appliedSeq == 0 ||
		resultFormat == 0 {
		return semantic("completion contains a zero generation, epoch, sequence, or format")
	}
	if resultLength > MaxCompletionResultBytes {
		if fromDecode {
			return semantic("completion contains an invalid scalar")
		}
		return ErrEnvelopeTooLarge
	}
	switch storage {
	case CompletionInline:
		if resultLength > MaxInlineCompletionBytes || resultLength != uint64(len(inlineResult)) {
			return semantic("inline completion length")
		}
		if resultDigest != completionResultDigest(resultCode, resultFormat, resultLength, inlineResult) {
			return semantic("inline completion result digest")
		}
	case CompletionDigestReference:
		if resultLength <= MaxInlineCompletionBytes || len(inlineResult) != 0 {
			return semantic("referenced completion length or inline bytes")
		}
	default:
		return semantic("unknown completion storage kind")
	}
	return nil
}

func validateCompletion(completion CompletionBytes, distStr, shardStr string, fromStrings bool) error {
	if err := validateCompletionFields(
		completion.ClusterID, completion.ClusterIncarnation, completion.ShardIncarnation,
		completion.GroupID, completion.ClientID, completion.Fingerprint, completion.ResultDigest,
		completion.TopologyRecoveryEpoch, completion.AllocationGeneration, completion.ReplicaSetVersion,
		completion.ActivePolicyGeneration, completion.ProtectionEpoch, completion.RoutingVersion,
		completion.RouteGeneration, completion.ClientEpoch, completion.ClientSequence,
		completion.AppliedSequence, completion.ResultCode, completion.ResultFormat,
		completion.Storage, completion.ResultLength, completion.InlineResult, false,
	); err != nil {
		return err
	}
	if len(completion.Tenant) == 0 || len(completion.Tenant) > MaxIdentityBytes {
		return semantic("tenant identity length")
	}
	if fromStrings {
		if err := validateTextIdentityString("distribution", distStr, MaxIdentityBytes); err != nil {
			return err
		}
		return validateTextIdentityString("shard", shardStr, MaxIdentityBytes)
	}
	if err := validateTextIdentityBytes("distribution", completion.Distribution, MaxIdentityBytes); err != nil {
		return err
	}
	return validateTextIdentityBytes("shard", completion.Shard, MaxIdentityBytes)
}

// OpenCompletion validates one exact completion and returns a borrowed view.
func OpenCompletion(src []byte) (CompletionView, error) {
	if err := openEnvelopeHeader(src, "completion", completionMagic, completionHeaderBytes, MaxCompletionEnvelopeBytes, func(format uint16) error {
		if format != completionCodecFormat {
			return unsupported("completion", format)
		}
		return nil
	}); err != nil {
		return CompletionView{}, err
	}
	total := binary.LittleEndian.Uint32(src[16:20])
	bodyBytes := binary.LittleEndian.Uint32(src[28:32])
	if err := verifyEnvelopeLengths(src, completionHeaderBytes, total, bodyBytes, "completion"); err != nil {
		return CompletionView{}, err
	}
	if src[11] != 0 || !allZero(src[278:288]) {
		return CompletionView{}, semantic("completion flags or reserved bytes")
	}

	var view CompletionView
	view.Storage = CompletionStorage(src[10])
	view.ResultFormat = binary.LittleEndian.Uint16(src[14:16])
	inlineBytes := int(binary.LittleEndian.Uint32(src[20:24]))
	view.ResultCode = binary.LittleEndian.Uint32(src[24:28])
	copy(view.ClusterID[:], src[32:48])
	copy(view.ClusterIncarnation[:], src[48:64])
	view.TopologyRecoveryEpoch = binary.LittleEndian.Uint64(src[64:72])
	copy(view.ShardIncarnation[:], src[72:88])
	copy(view.GroupID[:], src[88:104])
	view.AllocationGeneration = binary.LittleEndian.Uint64(src[104:112])
	view.ReplicaSetVersion = binary.LittleEndian.Uint64(src[112:120])
	view.ActivePolicyGeneration = binary.LittleEndian.Uint64(src[120:128])
	view.ProtectionEpoch = binary.LittleEndian.Uint64(src[128:136])
	view.RoutingVersion = binary.LittleEndian.Uint64(src[136:144])
	view.RouteGeneration = binary.LittleEndian.Uint64(src[144:152])
	copy(view.ClientID[:], src[152:168])
	view.ClientEpoch = binary.LittleEndian.Uint64(src[168:176])
	view.ClientSequence = binary.LittleEndian.Uint64(src[176:184])
	view.AppliedSequence = binary.LittleEndian.Uint64(src[184:192])
	copy(view.Fingerprint[:], src[192:224])
	copy(view.ResultDigest[:], src[224:256])
	copy(view.RetryHome[:], src[256:264])
	view.ResultLength = binary.LittleEndian.Uint64(src[264:272])

	if inlineBytes < 0 {
		return CompletionView{}, semantic("completion body lengths")
	}
	tenant, distribution, shard, cursor, err := openIdentitySlices(
		src, completionHeaderBytes, 272, inlineBytes,
		"completion body lengths", "completion text identity is not valid UTF-8",
	)
	if err != nil {
		return CompletionView{}, err
	}
	bodyEnd := len(src) - envelopeChecksumBytes
	view.Tenant, view.Distribution, view.Shard = tenant, distribution, shard
	view.InlineResult = src[cursor:bodyEnd:bodyEnd]
	if err := validateCompletionFields(
		view.ClusterID, view.ClusterIncarnation, view.ShardIncarnation,
		view.GroupID, view.ClientID, view.Fingerprint, view.ResultDigest,
		view.TopologyRecoveryEpoch, view.AllocationGeneration, view.ReplicaSetVersion,
		view.ActivePolicyGeneration, view.ProtectionEpoch, view.RoutingVersion,
		view.RouteGeneration, view.ClientEpoch, view.ClientSequence,
		view.AppliedSequence, view.ResultCode, view.ResultFormat,
		view.Storage, view.ResultLength, view.InlineResult, true,
	); err != nil {
		return CompletionView{}, err
	}
	view.raw = src[:len(src):len(src)]
	return view, nil
}
