package gateway

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/replication"
)

type targetMutationBuildMeta struct {
	hasReadChecks          bool
	hasObservedWriteChecks bool
	hasObservedAbsentPut   bool
	fallbackReadKeys       [][]byte
}

func appendRelationBatchKey(dst []byte, rel replication.RelationID, key []byte) []byte {
	dst = binary.LittleEndian.AppendUint64(dst[:0], uint64(rel))
	return append(dst, key...)
}

func estimatedMutationWireBytes(mut replication.Mutation) int {
	const mutationHeaderWireBytes = 8
	n := mutationHeaderWireBytes + len(mut.Key) + len(mut.Value)
	switch mut.Kind {
	case replication.MutationCheckDigestEqual, replication.MutationDeleteDigestEqual, replication.MutationPutDigestEqual:
		n += replication.MutationDigestCompareBytes
	}
	if mut.Times != nil {
		n += hlc.StatementTimesBytes
	}
	return n
}

func canAddIntentBuckets(
	scopes []distributedtxn.IntentScope,
	seenBuckets map[uint32]struct{},
	buckets []uint32,
) bool {
	newCount := 0
	for i, b := range buckets {
		if _, exists := seenBuckets[b]; exists {
			continue
		}
		dup := false
		for j := 0; j < i; j++ {
			if buckets[j] == b {
				dup = true
				break
			}
		}
		if !dup {
			newCount++
		}
	}
	if newCount == 0 || len(seenBuckets)+newCount <= distributedtxn.MaxIntentScopes {
		return true
	}
	candidate := make([]distributedtxn.IntentScope, len(scopes), len(scopes)+newCount)
	copy(candidate, scopes)
	for _, b := range buckets {
		if _, exists := seenBuckets[b]; !exists {
			candidate = append(candidate, distributedtxn.IntentScope{Start: b, End: b + 1})
		}
	}
	return len(coalesceIntentScopes(candidate)) <= distributedtxn.MaxIntentScopes
}

// The returned mutations borrow immutable intent
// bytes. Streamed callers serialize before chunk reuse. StageIntents
// owns the entire batch through resolution.
func (s *ReplicatedShardParticipantStore) buildTargetMutations(
	snap *Snapshot,
	intents []distributedtxn.WriteIntent,
	readKeys [][]byte,
	txnReads *txnReadLog,
	preImages map[string]replicatedPreImage,
) ([]replication.RelationMutationBatch, []distributedtxn.IntentScope, uint8, targetMutationBuildMeta, error) {
	if err := txnReads.err(); err != nil {
		return nil, nil, 0, targetMutationBuildMeta{}, err
	}
	type relMutationSlot struct {
		rel  replication.RelationID
		muts []replication.Mutation
	}
	var byRelation []relMutationSlot
	addRelMutation := func(rel replication.RelationID, mut replication.Mutation) {
		for i := range byRelation {
			if byRelation[i].rel == rel {
				byRelation[i].muts = append(byRelation[i].muts, mut)
				return
			}
		}
		byRelation = append(byRelation, relMutationSlot{rel: rel, muts: []replication.Mutation{mut}})
	}
	hasRel := func(rel replication.RelationID) bool {
		for i := range byRelation {
			if byRelation[i].rel == rel {
				return true
			}
		}
		return false
	}
	scopes := make([]distributedtxn.IntentScope, 0, len(intents)+len(readKeys))
	seenBuckets := make(map[uint32]struct{}, len(intents)+len(readKeys))
	checkKeys := readKeys
	if txnReads != nil && !txnReads.noLockedChecks {
		txnReads.forEachLocked(func(key []byte) {
			if len(checkKeys) == len(readKeys) {
				checkKeys = make([][]byte, len(readKeys), len(readKeys)+4)
				copy(checkKeys, readKeys)
			}
			checkKeys = append(checkKeys, bytes.Clone(key))
		})
	}
	// Only read assertions need relation deduplication. Deletes also
	// need multiplicities before an observed miss can become a check.
	var seenRelKeys bytemap.Set
	var relKeyBuf [128]byte
	trackRelKeys := len(checkKeys) != 0
	if trackRelKeys {
		seenRelKeys.Reserve(len(intents) + len(checkKeys))
	}
	var writeCounts bytemap.Table[uint32]
	trackWriteCounts := false
	for _, intent := range intents {
		if len(checkKeys) != 0 || intent.Op == distributedtxn.WriteOpDelete {
			trackWriteCounts = true
			writeCounts.Reserve(len(intents))
			for _, write := range intents {
				if p, ok := writeCounts.GetPtr(write.Key); ok {
					*p++
				} else {
					writeCounts.Put(write.Key, 1)
				}
			}
			break
		}
	}
	var (
		bucketBits     uint8
		haveBits       bool
		totalMutations int
		estimatedBytes int
		meta           targetMutationBuildMeta
	)

	for _, intent := range intents {
		if isDistributedGlobalIndexKey(intent.Key) {
			obs, hasObs := txnReads.lookup(intent.Key)
			rel, mut, b32, bits, observedCheck, gErr := s.buildGlobalIndexTargetMutation(snap, intent, obs, hasObs, preImages)
			if gErr != nil {
				return nil, nil, 0, targetMutationBuildMeta{}, gErr
			}
			if !haveBits {
				bucketBits = bits
				haveBits = true
			} else if bucketBits != bits {
				return nil, nil, 0, targetMutationBuildMeta{}, ErrReplicatedTransaction
			}
			scopes = append(scopes, distributedtxn.IntentScope{Start: b32, End: b32 + 1})
			seenBuckets[b32] = struct{}{}
			addRelMutation(rel, mut)
			if trackRelKeys {
				seenRelKeys.Add(appendRelationBatchKey(relKeyBuf[:0], rel, mut.Key))
			}
			totalMutations++
			estimatedBytes += estimatedMutationWireBytes(mut)
			if observedCheck {
				meta.hasObservedWriteChecks = true
			}
			continue
		}
		table, raw, ok := splitDistributedKey(intent.Key)
		if !ok {
			return nil, nil, 0, targetMutationBuildMeta{}, fmt.Errorf("gateway: invalid distributed intent key %q", intent.Key)
		}
		profile, spec, _, err := s.resolveTableProfile(snap, table)
		if err != nil {
			return nil, nil, 0, targetMutationBuildMeta{}, err
		}
		bits := spec.EffectiveBucketBits()
		if !haveBits {
			bucketBits = bits
			haveBits = true
		} else if bucketBits != bits {
			return nil, nil, 0, targetMutationBuildMeta{}, ErrReplicatedTransaction
		}

		obs, hasObs := txnReads.lookup(intent.Key)

		var orderedKey []byte
		if intent.Op == distributedtxn.WriteOpPut && len(intent.Value) > 0 {
			docOrderedKey, _, pkErr := extractDistributedPrimaryKey(intent.Value, profile.PrimaryKeys)
			if pkErr != nil {
				return nil, nil, 0, targetMutationBuildMeta{}, pkErr
			}
			orderedKey = docOrderedKey
		}
		if len(orderedKey) == 0 {
			orderedKey = bytes.Clone(raw)
		}
		point, ptErr := pointForOrderedCompositeKey(orderedKey, spec.Arity, bits)
		if ptErr != nil {
			return nil, nil, 0, targetMutationBuildMeta{}, ptErr
		}
		bucket, bucketOK := distribution.VirtualBucketForPoint(point, bits)
		if !bucketOK {
			return nil, nil, 0, targetMutationBuildMeta{}, ErrReplicatedTransaction
		}
		b32 := uint32(bucket)
		scopes = append(scopes, distributedtxn.IntentScope{Start: b32, End: b32 + 1})
		seenBuckets[b32] = struct{}{}

		var mut replication.Mutation
		switch intent.Op {
		case distributedtxn.WriteOpPut:
			if intent.Times == nil && snap.TableReadsClock(table) {
				// A rule that reads the clock was added after the row was
				// staged. The replicas would refuse it; a retry carries times.
				return nil, nil, 0, targetMutationBuildMeta{}, fmt.Errorf(
					"%w: a CHECK constraint was added to table %q during the transaction", distributedtxn.ErrTxnRestartRequired, table)
			}
			if hasObs && obs.found && obs.canUseDigestCheck() {
				mut = replication.Mutation{
					Kind:                replication.MutationPutDigestEqual,
					Key:                 orderedKey,
					Value:               intent.Value,
					Times:               intent.Times,
					ExpectedValueLength: obs.length,
					ExpectedValueDigest: replication.Digest(obs.hash),
				}
				meta.hasObservedWriteChecks = true
			} else if hasObs && !obs.found {
				mut = replication.Mutation{
					Kind:  replication.MutationPutAbsent,
					Key:   orderedKey,
					Value: intent.Value,
					Times: intent.Times,
				}
				meta.hasObservedWriteChecks = true
				meta.hasObservedAbsentPut = true
			} else {
				mut = replication.Mutation{
					Kind:  replication.MutationPut,
					Key:   orderedKey,
					Value: intent.Value,
					Times: intent.Times,
				}
			}
		case distributedtxn.WriteOpDelete:
			if hasObs && obs.found && obs.canUseDigestCheck() {
				mut = replication.Mutation{
					Kind:                replication.MutationDeleteDigestEqual,
					Key:                 orderedKey,
					ExpectedValueLength: obs.length,
					ExpectedValueDigest: replication.Digest(obs.hash),
				}
				meta.hasObservedWriteChecks = true
			} else if hasObs && !obs.found && trackWriteCounts {
				if wc, _ := writeCounts.Get(intent.Key); wc == 1 {
					mut = replication.Mutation{
						Kind: replication.MutationCheckAbsent,
						Key:  orderedKey,
					}
					meta.hasObservedWriteChecks = true
				} else {
					mut = replication.Mutation{
						Kind: replication.MutationDelete,
						Key:  orderedKey,
					}
				}
			} else {
				mut = replication.Mutation{
					Kind: replication.MutationDelete,
					Key:  orderedKey,
				}
			}
		default:
			return nil, nil, 0, targetMutationBuildMeta{}, ErrReplicatedTransaction
		}
		addRelMutation(profile.Relation, mut)
		if trackRelKeys {
			seenRelKeys.Add(appendRelationBatchKey(relKeyBuf[:0], profile.Relation, orderedKey))
		}
		totalMutations++
		estimatedBytes += estimatedMutationWireBytes(mut)
	}

	// Attach atomic shard-side read assertions (MutationCheckDigestEqual /
	// MutationCheckAbsent) for serializable read-only keys and locked preimages
	// (protecting against silent lost updates across Raft leader failover) that
	// fit within the shard's MaxDistinctMutations and command bounds. Any key
	// that was also written in this batch is already checked by its write
	// mutation above and must never be paired with a separate check mutation on
	// the same key.
	if len(checkKeys) > 0 {
		var seenReadKeys bytemap.Set
		seenReadKeys.Reserve(len(checkKeys))
		for _, rk := range checkKeys {
			if trackWriteCounts && writeCounts.Has(rk) {
				continue
			}
			if !seenReadKeys.Add(rk) {
				continue
			}

			obs, hasObs := txnReads.lookup(rk)
			if !hasObs || (obs.found && !obs.canUseDigestCheck()) {
				meta.fallbackReadKeys = append(meta.fallbackReadKeys, rk)
				continue
			}
			if isDistributedGlobalIndexKey(rk) {
				rel, mut, b32, bits, ok := s.buildGlobalIndexReadCheckMutation(snap, rk, obs)
				if !ok || (haveBits && bits != bucketBits) {
					meta.fallbackReadKeys = append(meta.fallbackReadKeys, rk)
					continue
				}
				relKey := appendRelationBatchKey(relKeyBuf[:0], rel, mut.Key)
				if seenRelKeys.Has(relKey) {
					continue
				}
				candBytes := estimatedMutationWireBytes(mut)
				// No count or byte bound: a target larger than one command is
				// staged as pages, so every check stays atomic.
				if (!hasRel(rel) && len(byRelation) >= replication.MaxRelationsPerBundle) ||
					!canAddIntentBuckets(scopes, seenBuckets, []uint32{b32}) {
					meta.fallbackReadKeys = append(meta.fallbackReadKeys, rk)
					continue
				}
				if !haveBits {
					bucketBits = bits
					haveBits = true
				}
				addRelMutation(rel, mut)
				seenRelKeys.Add(relKey)
				scopes = append(scopes, distributedtxn.IntentScope{Start: b32, End: b32 + 1})
				seenBuckets[b32] = struct{}{}
				totalMutations++
				estimatedBytes += candBytes
				meta.hasReadChecks = true
				continue
			}
			table, raw, ok := splitDistributedKey(rk)
			if !ok {
				return nil, nil, 0, targetMutationBuildMeta{}, fmt.Errorf("gateway: invalid distributed read key %q", rk)
			}
			profile, spec, _, err := s.resolveTableProfile(snap, table)
			if err != nil {
				meta.fallbackReadKeys = append(meta.fallbackReadKeys, rk)
				continue
			}
			bits := spec.EffectiveBucketBits()
			if haveBits && bits != bucketBits {
				meta.fallbackReadKeys = append(meta.fallbackReadKeys, rk)
				continue
			}

			if len(raw) > replication.MaxMutationKeyBytes ||
				(profile.MaxKeyBytes > 0 && len(raw) > int(profile.MaxKeyBytes)) {
				meta.fallbackReadKeys = append(meta.fallbackReadKeys, rk)
				continue
			}
			relKey := appendRelationBatchKey(relKeyBuf[:0], profile.Relation, raw)
			if seenRelKeys.Has(relKey) {
				continue
			}
			point, ptErr := pointForOrderedCompositeKey(raw, spec.Arity, bits)
			if ptErr != nil {
				meta.fallbackReadKeys = append(meta.fallbackReadKeys, rk)
				continue
			}
			bucket, bucketOK := distribution.VirtualBucketForPoint(point, bits)
			if !bucketOK {
				meta.fallbackReadKeys = append(meta.fallbackReadKeys, rk)
				continue
			}
			b32 := uint32(bucket)
			if (!hasRel(profile.Relation) && len(byRelation) >= replication.MaxRelationsPerBundle) ||
				!canAddIntentBuckets(scopes, seenBuckets, []uint32{b32}) {
				meta.fallbackReadKeys = append(meta.fallbackReadKeys, rk)
				continue
			}
			mut := replication.Mutation{Kind: replication.MutationCheckAbsent, Key: bytes.Clone(raw)}
			if obs.found {
				mut.Kind = replication.MutationCheckDigestEqual
				mut.ExpectedValueLength = obs.length
				mut.ExpectedValueDigest = replication.Digest(obs.hash)
			}
			if !haveBits {
				bucketBits = bits
				haveBits = true
			}
			addRelMutation(profile.Relation, mut)
			seenRelKeys.Add(relKey)
			scopes = append(scopes, distributedtxn.IntentScope{Start: b32, End: b32 + 1})
			seenBuckets[b32] = struct{}{}
			totalMutations++
			estimatedBytes += estimatedMutationWireBytes(mut)
			meta.hasReadChecks = true
		}
	}

	if len(byRelation) == 0 {
		return nil, nil, 0, meta, nil
	}

	batches := make([]replication.RelationMutationBatch, len(byRelation))
	for i := range byRelation {
		muts := byRelation[i].muts
		slices.SortFunc(muts, func(a, b replication.Mutation) int {
			return bytes.Compare(a.Key, b.Key)
		})
		batches[i] = replication.RelationMutationBatch{
			Relation:  byRelation[i].rel,
			Mutations: muts,
		}
	}
	slices.SortFunc(batches, func(a, b replication.RelationMutationBatch) int {
		if a.Relation < b.Relation {
			return -1
		}
		if a.Relation > b.Relation {
			return 1
		}
		return 0
	})
	scopes = coalesceIntentScopes(scopes)
	if !distributedtxn.ValidateIntentScopes(scopes, bucketBits) {
		return nil, nil, 0, targetMutationBuildMeta{}, ErrReplicatedTransaction
	}
	return batches, scopes, bucketBits, meta, nil
}

func (s *ReplicatedShardParticipantStore) validateFallbackReadKeys(
	ctx context.Context,
	groupID uint64,
	keys [][]byte,
	txnReads *txnReadLog,
) error {
	if len(keys) == 0 {
		return nil
	}
	queries := make([]replicatedPointBatchQuery, 0, len(keys))
	obsList := make([]observedKeySnapshot, 0, len(keys))
	hasObsList := make([]bool, 0, len(keys))
	for _, key := range keys {
		table, orderedKey, ok := splitDistributedKey(key)
		if !ok && !isDistributedGlobalIndexKey(key) {
			return fmt.Errorf("gateway: invalid distributed read key %q", key)
		}
		obs, hasObs := txnReads.lookup(key)
		queries = append(queries, replicatedPointBatchQuery{key: key, table: table, orderedKey: orderedKey})
		obsList = append(obsList, obs)
		hasObsList = append(hasObsList, hasObs)
	}
	answers, err := s.readPointsBatchFromShard(ctx, groupID, queries)
	if err != nil {
		if errors.Is(err, ErrReplicatedReadIntentActive) {
			s.settleIntentConflict(ctx, groupID, err)
			return distributedtxn.ErrSerializationFailure
		}
		return err
	}
	for i, ans := range answers {
		if hasObsList[i] && !obsList[i].matches(ans.Found, ans.Value) {
			return distributedtxn.ErrSerializationFailure
		}
	}
	return nil
}

// settleWriteIntentConflict settles the transaction whose intent refused a
// stage on groupID. The stage outcome names no owner, so the stage's own
// keys are probed with one batched point read: the read is refused by the
// first key's intent and names its owner (settleIntentConflict). A probe
// that meets no intent settles nothing, since nothing blocks the retry.
func (s *ReplicatedShardParticipantStore) settleWriteIntentConflict(
	ctx context.Context,
	groupID uint64,
	intents []distributedtxn.WriteIntent,
) {
	if s.txnRecords.Load() == nil || len(intents) == 0 {
		return
	}
	queries := make([]replicatedPointBatchQuery, 0, len(intents))
	for _, intent := range intents {
		table, orderedKey, ok := splitDistributedKey(intent.Key)
		if !ok && !isDistributedGlobalIndexKey(intent.Key) {
			continue
		}
		queries = append(queries, replicatedPointBatchQuery{key: intent.Key, table: table, orderedKey: orderedKey})
	}
	if len(queries) == 0 {
		return
	}
	if _, err := s.readPointsBatchFromShard(ctx, groupID, queries); errors.Is(err, ErrReplicatedReadIntentActive) {
		s.settleIntentConflict(ctx, groupID, err)
	}
}

func (s *ReplicatedShardParticipantStore) encodeTargetCommand(
	route ReplicatedRoute,
	control distributedtxn.ReplicatedCommand,
	batches []replication.RelationMutationBatch,
) ([]byte, error) {
	controlBytes, err := distributedtxn.AppendReplicatedCommand(nil, control)
	if err != nil {
		return nil, err
	}
	seq, err := replication.TransactionClientSequence(controlBytes)
	if err != nil {
		return nil, err
	}
	outer := replicatedTransactionCommandHeader(
		route, s.tenant,
		s.deriveRetryHome(control.ID, control.Operation),
		replication.ID128(control.ID),
		uint64(control.Role),
		seq,
	)
	outer.Kind = replication.CommandTransaction
	outer.AuthorityClass = replication.CommandAuthorityMembershipStableData
	outer.Transaction = controlBytes
	outer.Batches = batches
	outer.Fingerprint = nativeCommandFingerprint(outer)
	return replication.AppendCommand(nil, outer)
}

func cloneWriteIntents(intents []distributedtxn.WriteIntent) []distributedtxn.WriteIntent {
	var size int
	for _, w := range intents {
		size += len(w.Key) + len(w.Value)
		if w.Times != nil {
			size += hlc.StatementTimesBytes
		}
	}
	chunk := intentChunk{
		intents: make([]distributedtxn.WriteIntent, 0, len(intents)),
		arena:   make([]byte, 0, size),
	}
	for _, w := range intents {
		chunk.add(w)
	}
	return chunk.intents
}
