package replicatedstate

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"hash"
	"slices"

	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/internal/routegate"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
)

const deterministicApplySemantics = "vibejson-strict;last-mutation-per-key-wins;" +
	"json-canonical-afterimage-before-validation-condition-capture-hash-persistence;" +
	"validate-final-against-snapshot;delete-absent-and-put-equal-are-noops;" +
	"strict-put-absent-conflict;put-present-missing-zero-rows;" +
	"json-put-if-absent-validates-candidate-before-existing-zero-row-noop;" +
	"json-conflict-vuc3-validates-candidate-template-bindings-before-branch;shared-scalar-current-excluded-where-folds-bool-constants-once-true-before-simultaneous-lazy-rhs;false-unknown-noop-after-current-ownership-fence;template-nodes16384-depth128-assignments1024-params1024-work16MiB;canonical-current-row-patch;duplicate-conflict-key-invalid;" +
	"json-int64-delta-applies-at-raft-index-exact-arbitrary-width-integer-null-propagates;" +
	"json-relation-affected-rows;global-index-results-excluded;fixed-mutation-result-int64;" +
	"mutation-validation-result-map;bytewise-changed-key-order;" +
	"ordered-client-session-sequences;authority-class-bound-session-identity;" +
	"cumulative-ack-through;" +
	"fixed-retry-ring;explicit-session-open;raft-index-session-epoch;" +
	"shard-epoch-high-water;explicit-session-retirement;terminal-retire-only;" +
	"exact-retired-session-release;terminal-stale-retire-unstored;" +
	"data-shard-raft-ordered-route-gate;shared-data-authority;exclusive-topology-authority;" +
	"fixed-route-gate-command-outcome;epoch-fenced-release-tombstones;" +
	"absolute-session-lease;lease-deadline-cas;sequenced-session-revoke;" +
	"stable-logical-command-digest;data-chain-value-descriptor-sha256;" +
	"single-participant-issuer-lane-terminal-retry-witness;" +
	"json-int64-delta-jid2-simultaneous-independent-fields"

// deterministicRelationApplySemantics freezes the relation and conditional
// mutation behavior shared by compact singleton and multi-relation commands.
const deterministicBundleApplySemantics = "ordered-dense-relation-batches;" +
	"one-checkpoint-group-publication;all-relations-or-none;" +
	"mutable-owned-range-proof-or-complete-keyspace;wrong-shard-prepare-vote;" +
	"global-put-absent-or-vibejson-semantic-equal;" +
	"global-delete-raw-length-and-sha256-equal;" +
	"json-put-absent-or-canonical-equal;json-put-raw-length-and-sha256-equal;" +
	"json-delete-raw-length-and-sha256-equal;" +
	"global-duplicate-key-conflict;byte-native-global-locator-array;" +
	"read-only-check-raw-length-and-sha256-equal-or-absent-after-ownership-fence;" +
	"check-shares-key-invalid;check-holds-prepare-intent;" +
	"fused-prepare-foreign-intent-rejected-vote;" +
	"manifest-step-in-place;command-schema-generation-from-manifest-floor"

var (
	canonicalImageDigestDomain = []byte("vibedb/replicated-state/logical-image\x00")
	dataChainSeedDigestDomain  = []byte("vibedb/replicated-state/data-chain-seed\x00")
	dataChainDigestDomain      = []byte("vibedb/replicated-state/data-chain/value-descriptor-sha256\x00")
	applyContractDigestDomain  = []byte("vibedb/replicated-state/apply-contract\x00")
	dataChainMarkers           = [2][1]byte{{0}, {1}}
	applySemanticsDigest       = sha256.Sum256([]byte(deterministicApplySemantics))
	bundleApplySemanticsDigest = sha256.Sum256([]byte(deterministicBundleApplySemantics))
)

const (
	finalMutationDelete uint8 = 1 << iota
	finalMutationBeforeFound
	finalMutationDescribed
	finalMutationReturnDoc
)

type finalMutation struct {
	key             []byte
	value           []byte
	before          []byte
	ordinal         uint16
	descriptorIndex uint16
	condition       mutationCondition
	flags           uint8
}

func finalMutationFlags(del, beforeFound, described, returnDoc bool) uint8 {
	var f uint8
	if del {
		f |= finalMutationDelete
	}
	if beforeFound {
		f |= finalMutationBeforeFound
	}
	if described {
		f |= finalMutationDescribed
	}
	if returnDoc {
		f |= finalMutationReturnDoc
	}
	return f
}

func (m *finalMutation) isDelete() bool        { return m.flags&finalMutationDelete != 0 }
func (m *finalMutation) isBeforeFound() bool   { return m.flags&finalMutationBeforeFound != 0 }
func (m *finalMutation) isDescribed() bool     { return m.flags&finalMutationDescribed != 0 }
func (m *finalMutation) isReturnDoc() bool     { return m.flags&finalMutationReturnDoc != 0 }
func (m *finalMutation) setDelete(v bool)      { m.setFlag(finalMutationDelete, v) }
func (m *finalMutation) setBeforeFound(v bool) { m.setFlag(finalMutationBeforeFound, v) }
func (m *finalMutation) setDescribed(v bool)   { m.setFlag(finalMutationDescribed, v) }
func (m *finalMutation) setReturnDoc(v bool)   { m.setFlag(finalMutationReturnDoc, v) }
func (m *finalMutation) setFlag(bit uint8, v bool) {
	if v {
		m.flags |= bit
	} else {
		m.flags &^= bit
	}
}

type mutationCondition uint8

const (
	mutationUnconditional mutationCondition = iota
	mutationPutAbsentOrEqual
	mutationDeleteDigestEqual
	mutationPutDigestEqual
	mutationPutAbsent
	mutationPutPresent
	mutationPutIfAbsent
	mutationPutConflict
	mutationJSONInt64Delta
	// The two check conditions are read-only assertions. They never reach the
	// planned change list, so no descriptor, data-chain, or capture path sees
	// them.
	mutationCheckDigestEqual
	mutationCheckAbsent
)

// mutationValueDescriptor is transient batch workspace, never per-Machine
// state. Singleton apply keeps the raw before/after slices it already owns.
// batched apply stores fixed descriptors here so finalMutation stays compact.
type mutationValueDescriptor struct {
	beforeDigest [sha256.Size]byte
	afterDigest  [sha256.Size]byte
	beforeLength uint64
	afterLength  uint64
}

type canonicalImageHasher struct {
	frame     [9]byte
	nameBuf   [64]byte
	result    [sha256.Size]byte
	h         hash.Hash
	validator MutationValidator
}

// dataChainHasher owns the small values that cross hash.Hash's interface
// boundary. Keeping them with the reusable SHA state prevents per-command
// escape allocations without retaining command-sized payloads.
type dataChainHasher struct {
	h        hash.Hash
	length   [8]byte
	previous [32]byte
	contract [32]byte
	result   [32]byte
}

func newDataChainHasher() *dataChainHasher {
	return &dataChainHasher{h: sha256.New()}
}

func (h *dataChainHasher) writeFrame(value []byte) {
	binary.LittleEndian.PutUint64(h.length[:], uint64(len(value)))
	_, _ = h.h.Write(h.length[:])
	_, _ = h.h.Write(value)
}

func (h *dataChainHasher) writeValueDescriptor(
	found bool,
	length uint64,
	digest *[sha256.Size]byte,
) {
	marker := 0
	if found {
		marker = 1
	}
	_, _ = h.h.Write(dataChainMarkers[marker][:])
	binary.LittleEndian.PutUint64(h.length[:], length)
	_, _ = h.h.Write(h.length[:])
	if digest == nil {
		h.result = [32]byte{}
		digest = &h.result
	}
	_, _ = h.h.Write(digest[:])
}

func newCanonicalImageHasher(
	name string,
	validation ValidationProfile,
	validationDigest [32]byte,
	validator MutationValidator,
) (*canonicalImageHasher, error) {
	dst := &canonicalImageHasher{}
	if err := initCanonicalImageHasher(dst, sha256.New(), name, validation, validationDigest, validator); err != nil {
		return nil, err
	}
	return dst, nil
}

func initCanonicalImageHasher(
	dst *canonicalImageHasher,
	h hash.Hash,
	name string,
	validation ValidationProfile,
	validationDigest [32]byte,
	validator MutationValidator,
) error {
	if validation != ValidationDeterministicMutation ||
		validationDigest == ([32]byte{}) || validator == nil {
		return ErrInvalidTable
	}
	h.Reset()
	dst.h = h
	dst.validator = validator
	dst.result = validationDigest
	_, _ = h.Write(canonicalImageDigestDomain)
	dst.frame[0] = byte(validation)
	_, _ = h.Write(dst.frame[:1])
	_, _ = h.Write(dst.result[:])
	binary.LittleEndian.PutUint64(dst.frame[1:], uint64(len(name)))
	_, _ = h.Write(dst.frame[1:])
	for len(name) > 0 {
		n := copy(dst.nameBuf[:], name)
		_, _ = h.Write(dst.nameBuf[:n])
		name = name[n:]
	}
	return nil
}

func (h *canonicalImageHasher) add(key, value []byte) error {
	if h == nil || h.h == nil || h.validator == nil {
		return ErrInvalidTable
	}
	if err := validateImageRow(h.validator, key, value); err != nil {
		return err
	}
	h.frame[0] = 1
	binary.LittleEndian.PutUint64(h.frame[1:], uint64(len(key)))
	_, _ = h.h.Write(h.frame[:])
	_, _ = h.h.Write(key)
	binary.LittleEndian.PutUint64(h.frame[1:], uint64(len(value)))
	_, _ = h.h.Write(h.frame[1:])
	_, _ = h.h.Write(value)
	return nil
}

func (h *canonicalImageHasher) sum() [32]byte {
	if h == nil || h.h == nil {
		return [32]byte{}
	}
	h.frame[0] = 0
	_, _ = h.h.Write(h.frame[:1])
	_ = h.h.Sum(h.result[:0])
	return h.result
}

// canonicalImageDigest performs the intentionally cold, complete logical
// image audit used at reopen, snapshot certification, and explicit audit
// boundaries. Normal command planning must use transitionDigest.
func canonicalImageDigest(
	name string,
	validation ValidationProfile,
	validationDigest [32]byte,
	validator MutationValidator,
	snapshot *durable.Snapshot,
	overlay []finalMutation,
) ([32]byte, error) {
	h, err := newCanonicalImageHasher(name, validation, validationDigest, validator)
	if err != nil {
		return [32]byte{}, err
	}

	ordered := slices.Clone(overlay)
	slices.SortFunc(ordered, func(a, b finalMutation) int {
		return bytes.Compare(a.key, b.key)
	})
	next := 0
	if snapshot != nil {
		err := snapshot.RangeDocuments(func(key, value []byte) error {
			for next < len(ordered) && bytes.Compare(ordered[next].key, key) < 0 {
				if !ordered[next].isDelete() {
					if err := h.add(ordered[next].key, ordered[next].value); err != nil {
						return err
					}
				}
				next++
			}
			if next < len(ordered) && bytes.Equal(ordered[next].key, key) {
				if !ordered[next].isDelete() {
					if err := h.add(ordered[next].key, ordered[next].value); err != nil {
						return err
					}
				}
				next++
				return nil
			}
			return h.add(key, value)
		})
		if err != nil {
			return [32]byte{}, err
		}
	}
	for next < len(ordered) {
		if !ordered[next].isDelete() {
			if err := h.add(ordered[next].key, ordered[next].value); err != nil {
				return [32]byte{}, err
			}
		}
		next++
	}
	return h.sum(), nil
}

// dataChainSeedDigest starts a transition history from a certified image and
// its frozen result contract. Domain separation keeps the history fence
// distinct from the canonical image identity even before the first mutation.
func dataChainSeedDigest(
	applyContractDigest [32]byte,
	imageDigest [32]byte,
) ([32]byte, error) {
	if applyContractDigest == ([32]byte{}) || imageDigest == ([32]byte{}) {
		return [32]byte{}, ErrInvalidTable
	}
	var frame [128]byte
	n := copy(frame[:], dataChainSeedDigestDomain)
	n += copy(frame[n:], applyContractDigest[:])
	n += copy(frame[n:], imageDigest[:])
	return sha256.Sum256(frame[:n]), nil
}

// transitionDigest advances the replicated logical identity from only
// the exact changed rows. changes must be unique and key ordered. The chain is
// deterministic and independent of shard cardinality. Unlike the certified
// image digest it intentionally commits to transition history as well as the
// resulting values.
func (workspace *dataChainHasher) transitionDigest(
	previous [32]byte,
	applyContractDigest [32]byte,
	changes []finalMutation,
	descriptors []mutationValueDescriptor,
) ([32]byte, error) {
	if previous == ([32]byte{}) || applyContractDigest == ([32]byte{}) ||
		len(changes) == 0 {
		return [32]byte{}, ErrInvalidTable
	}
	if workspace == nil {
		workspace = newDataChainHasher()
	} else if workspace.h == nil {
		return [32]byte{}, ErrInvalidTable
	}
	workspace.h.Reset()
	workspace.previous = previous
	workspace.contract = applyContractDigest
	h := workspace.h
	_, _ = h.Write(dataChainDigestDomain)
	_, _ = h.Write(workspace.previous[:])
	_, _ = h.Write(workspace.contract[:])
	binary.LittleEndian.PutUint64(workspace.length[:], uint64(len(changes)))
	_, _ = h.Write(workspace.length[:])
	var prior []byte
	for index := range changes {
		change := &changes[index]
		var descriptor *mutationValueDescriptor
		if change.isDescribed() {
			if int(change.descriptorIndex) >= len(descriptors) {
				return [32]byte{}, ErrInvalidTable
			}
			descriptor = &descriptors[change.descriptorIndex]
		} else if change.descriptorIndex != 0 {
			return [32]byte{}, ErrInvalidTable
		}
		if len(change.key) == 0 || prior != nil && bytes.Compare(prior, change.key) >= 0 ||
			change.isDelete() && !change.isBeforeFound() || descriptor != nil &&
			((!change.isBeforeFound() && (descriptor.beforeLength != 0 ||
				descriptor.beforeDigest != ([sha256.Size]byte{}))) ||
				(change.isDelete() && (descriptor.afterLength != 0 ||
					descriptor.afterDigest != ([sha256.Size]byte{})))) {
			return [32]byte{}, ErrInvalidTable
		}
		if change.isBeforeFound() {
			if descriptor != nil {
				workspace.writeValueDescriptor(
					true, descriptor.beforeLength, &descriptor.beforeDigest,
				)
			} else {
				if change.before == nil {
					return [32]byte{}, ErrInvalidTable
				}
				workspace.result = sha256.Sum256(change.before)
				workspace.writeValueDescriptor(
					true, uint64(len(change.before)), &workspace.result,
				)
			}
		} else {
			workspace.writeValueDescriptor(false, 0, nil)
		}
		if change.isDelete() {
			workspace.writeValueDescriptor(false, 0, nil)
		} else if descriptor != nil {
			workspace.writeValueDescriptor(
				true, descriptor.afterLength, &descriptor.afterDigest,
			)
		} else {
			if change.value == nil {
				return [32]byte{}, ErrInvalidTable
			}
			workspace.result = sha256.Sum256(change.value)
			workspace.writeValueDescriptor(
				true, uint64(len(change.value)), &workspace.result,
			)
		}
		workspace.writeFrame(change.key)
		prior = change.key
	}
	_ = h.Sum(workspace.result[:0])
	return workspace.result, nil
}

// bundleApplyContractDigest binds the sole deterministic relation model used
// by compact singleton and multi-relation commands. Local capture and
// checkpoint plumbing is excluded because replicas may configure it
// independently.
func bundleApplyContractDigest(
	manifest [sha256.Size]byte,
	relations []relationTable,
	maxSessions uint64,
	retryWindow uint16,
	requestLedgerCapacity uint64,
	requestLedgerCleanupReserve uint64,
	requestLedgerRange RequestLedgerRange,
	routeGateMaxRecords uint64,
) ([sha256.Size]byte, error) {
	if manifest == ([sha256.Size]byte{}) || len(relations) == 0 ||
		maxSessions == 0 || retryWindow == 0 || routeGateMaxRecords == 0 {
		return [sha256.Size]byte{}, ErrInvalidTable
	}
	h := sha256.New()
	_, _ = h.Write(applyContractDigestDomain)
	_, _ = h.Write(manifest[:])
	_, _ = h.Write(applySemanticsDigest[:])
	_, _ = h.Write(bundleApplySemanticsDigest[:])
	var grammar [4 + 42*4]byte
	binary.LittleEndian.PutUint16(grammar[0:2], ResultFormatMutation)
	binary.LittleEndian.PutUint16(grammar[2:4], ResultFormatRouteGate)
	for index, code := range [...]uint32{
		ResultApplied,
		ResultStaleFence,
		ResultUnknownRelation,
		ResultInvalidDocument,
		ResultTargetBound,
		ResultWrongShard,
		ResultSessionRetired,
		ResultSessionOpened,
		ResultSessionRenewed,
		ResultSessionRevoked,
		ResultIndexConflict,
		ResultIntentBusy,
		ResultKeyExists,
		ResultUniqueIndexViolation,
		ResultNotNullViolation,
		ResultTypeViolation,
		MaxDistinctMutations,
		uint32(replication.MutationPut),
		uint32(replication.MutationDelete),
		uint32(replication.MutationPutAbsentOrEqual),
		uint32(replication.MutationDeleteDigestEqual),
		uint32(replication.MutationPutDigestEqual),
		uint32(replication.MutationPutAbsent),
		uint32(replication.MutationPutPresent),
		uint32(replication.MutationPutIfAbsent),
		uint32(replication.MutationPutConflict),
		uint32(replication.MutationJSONInt64Delta),
		uint32(replication.MutationCheckDigestEqual),
		uint32(replication.MutationCheckAbsent),
		replication.MutationDigestCompareBytes,
		ResultRouteGate,
		uint32(replication.CommandRouteGate),
		routegate.CommandBytes,
		routegate.OutcomeBytes,
		routegate.HeadBytes,
		routegate.StoredPinBytes,
		uint32(routegate.OperationBeginExclusive),
		uint32(routegate.OperationReleaseExclusive),
		uint32(routegate.OperationCompactReleased),
		uint32(routegate.ReasonExhausted),
		uint32(routegate.PinReleased),
		uint32(routegate.DrainReleased),
	} {
		binary.LittleEndian.PutUint32(grammar[4+index*4:4+(index+1)*4], code)
	}
	_, _ = h.Write(grammar[:])
	var fixed [26]byte
	binary.LittleEndian.PutUint64(fixed[0:8], maxSessions)
	binary.LittleEndian.PutUint16(fixed[8:10], retryWindow)
	binary.LittleEndian.PutUint64(fixed[10:18], MaxSessionRetryWindow)
	binary.LittleEndian.PutUint64(fixed[18:26], routeGateMaxRecords)
	_, _ = h.Write(fixed[:])
	executionSessions, ok := executionSessionContractFrame(retryWindow)
	if !ok {
		return [sha256.Size]byte{}, ErrInvalidTable
	}
	_, _ = h.Write(executionSessions[:])
	if requestLedgerCapacity != 0 || requestLedgerCleanupReserve != 0 {
		if !requestLedgerRange.valid() {
			return [sha256.Size]byte{}, ErrInvalidTable
		}
		var ledger [16]byte
		binary.LittleEndian.PutUint64(ledger[0:8], requestLedgerCapacity)
		binary.LittleEndian.PutUint64(ledger[8:16], requestLedgerCleanupReserve)
		_, _ = h.Write(ledger[:])
		_, _ = h.Write(requestLedgerRange.Start[:])
		_, _ = h.Write(requestLedgerRange.End[:])
		_, _ = h.Write(requestLedgerRange.Identity[:])
		semantics := requestledger.SemanticsDigest()
		_, _ = h.Write(semantics[:])
		var resultGrammar [22]byte
		binary.LittleEndian.PutUint16(resultGrammar[0:2], ResultFormatRequestLedger)
		binary.LittleEndian.PutUint32(resultGrammar[2:6], ResultRequestLedgerConflict)
		binary.LittleEndian.PutUint32(resultGrammar[6:10], ResultRequestLedgerCapacity)
		binary.LittleEndian.PutUint32(resultGrammar[10:14], ResultRequestLedgerNotFound)
		binary.LittleEndian.PutUint32(resultGrammar[14:18], ResultRequestLedgerWrongRange)
		binary.LittleEndian.PutUint32(resultGrammar[18:22], RequestLedgerCompletionResultBytes)
		_, _ = h.Write(resultGrammar[:])
	} else if requestLedgerRange.enabled() {
		return [sha256.Size]byte{}, ErrInvalidTable
	}
	var result [sha256.Size]byte
	_ = h.Sum(result[:0])
	return result, nil
}

func validateImageRow(validator MutationValidator, key, value []byte) error {
	if err := vibejson.Validate(value); err != nil {
		return fmt.Errorf("%w: malformed JSON in logical image", ErrSchemaProfile)
	}
	// An image may contain rows committed before a write-time trigger
	// was installed. Continue to verify schema, checks, key and placement.
	var result MutationValidation
	if historical, ok := validator.(interface {
		ValidateImageRow(key, value []byte) MutationValidation
	}); ok {
		result = historical.ValidateImageRow(key, value)
	} else {
		result = validator.ValidatePut(key, value)
	}
	switch result {
	case MutationValidationAccept:
	case MutationValidationInvalid, MutationValidationNotNull, MutationValidationType:
		return fmt.Errorf("%w: logical image contains an invalid row", ErrSchemaProfile)
	case MutationValidationTargetBound:
		return fmt.Errorf("%w: logical image row exceeds the validator target", ErrSchemaProfile)
	case MutationValidationWrongShard:
		return fmt.Errorf("%w: logical image row belongs to another shard", ErrSchemaProfile)
	default:
		return fmt.Errorf("%w: mutation validator returned %d", ErrInvalidTable, result)
	}
	return nil
}
