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
	"github.com/thesyncim/vibedb/internal/memlife"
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

type targetMutationRelSlot struct {
	rel  replication.RelationID
	muts []replication.Mutation
}

type targetMutationScratch struct {
	relSlots     []targetMutationRelSlot
	relMuts      [][]replication.Mutation
	scopes       []distributedtxn.IntentScope
	batches      []replication.RelationMutationBatch
	checkKeys    [][]byte
	keyArena     []byte
	seenBuckets  intentBucketSet
	seenRelKeys  bytemap.Set
	seenReadKeys bytemap.Set
	writeCounts  bytemap.Table[uint32]
	candScopes   []distributedtxn.IntentScope
}

func (sc *targetMutationScratch) reset() {
	for i := range sc.relSlots {
		clear(sc.relMuts[i])
		sc.relMuts[i] = sc.relMuts[i][:0]
		sc.relSlots[i] = targetMutationRelSlot{}
	}
	sc.relSlots = sc.relSlots[:0]
	sc.scopes = sc.scopes[:0]
	clear(sc.batches)
	sc.batches = sc.batches[:0]
	clear(sc.checkKeys)
	sc.checkKeys = sc.checkKeys[:0]
	sc.keyArena = sc.keyArena[:0]
	sc.seenBuckets.reset()
	sc.seenRelKeys.Reset()
	sc.seenReadKeys.Reset()
	sc.writeCounts.Reset()
	sc.candScopes = sc.candScopes[:0]
}

func (sc *targetMutationScratch) resetForPool() bool {
	sc.reset()
	sc.relSlots = memlife.ReuseCap(sc.relSlots, 32)
	if len(sc.relMuts) > 32 {
		sc.relMuts = nil
	} else {
		for i := range sc.relMuts {
			sc.relMuts[i] = memlife.ResetSlice(sc.relMuts[i], 256)
		}
	}
	sc.scopes = memlife.ReuseCap(sc.scopes, 256)
	sc.batches = memlife.ResetSlice(sc.batches, 32)
	sc.checkKeys = memlife.ResetSlice(sc.checkKeys, 256)
	sc.keyArena = memlife.ReuseBytes(sc.keyArena, 64<<10)
	sc.seenBuckets.trim()
	sc.candScopes = memlife.ReuseCap(sc.candScopes, 256)
	return true
}

func (sc *targetMutationScratch) addRelMutation(rel replication.RelationID, mut replication.Mutation) {
	for i := range sc.relSlots {
		if sc.relSlots[i].rel == rel {
			sc.relMuts[i] = append(sc.relMuts[i], mut)
			sc.relSlots[i].muts = sc.relMuts[i]
			return
		}
	}
	idx := len(sc.relSlots)
	if idx >= len(sc.relMuts) {
		sc.relMuts = append(sc.relMuts, make([]replication.Mutation, 0, 4))
	}
	sc.relMuts[idx] = append(sc.relMuts[idx][:0], mut)
	sc.relSlots = append(sc.relSlots, targetMutationRelSlot{rel: rel, muts: sc.relMuts[idx]})
}

var targetMutationScratchPool = memlife.NewPool(func() *targetMutationScratch {
	return &targetMutationScratch{
		relSlots: make([]targetMutationRelSlot, 0, 2),
		relMuts:  [][]replication.Mutation{make([]replication.Mutation, 0, 4)},
		scopes:   make([]distributedtxn.IntentScope, 0, 8),
		batches:  make([]replication.RelationMutationBatch, 0, 2),
		keyArena: make([]byte, 0, 256),
	}
}, (*targetMutationScratch).resetForPool)

func canAddIntentBuckets(
	scopes []distributedtxn.IntentScope,
	seenBuckets *intentBucketSet,
	buckets []uint32,
	candBuf []distributedtxn.IntentScope,
) (bool, []distributedtxn.IntentScope) {
	newCount := 0
	for i, b := range buckets {
		if seenBuckets.has(b) {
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
	if newCount == 0 || seenBuckets.len()+newCount <= distributedtxn.MaxIntentScopes {
		return true, candBuf
	}
	need := len(scopes) + newCount
	if cap(candBuf) < need {
		candBuf = make([]distributedtxn.IntentScope, len(scopes), need)
	} else {
		candBuf = candBuf[:len(scopes)]
	}
	copy(candBuf, scopes)
	for _, b := range buckets {
		if !seenBuckets.has(b) {
			candBuf = append(candBuf, distributedtxn.IntentScope{Start: b, End: b + 1})
		}
	}
	return len(coalesceIntentScopes(candBuf)) <= distributedtxn.MaxIntentScopes, candBuf
}

type intentBucketSet struct {
	inline   [8]uint32
	n        int
	overflow []uint32
	table    []uint32 // open-addressed, stores overflow index + 1 (0 = empty)
}

func intentBucketHash(b uint32) uint32 {
	x := b
	x ^= x >> 16
	x *= 0x7feb352d
	x ^= x >> 15
	x *= 0x846ca68b
	x ^= x >> 16
	return x
}

func (s *intentBucketSet) reset() {
	s.n = 0
	s.overflow = s.overflow[:0]
	if len(s.table) > 0 {
		clear(s.table)
	}
}

func (s *intentBucketSet) trim() {
	s.reset()
	if cap(s.overflow) > 256 {
		s.overflow = nil
	}
	if cap(s.table) > 512 {
		s.table = nil
	}
}

func (s *intentBucketSet) has(b uint32) bool {
	if len(s.overflow) > 0 {
		mask := uint32(len(s.table) - 1)
		for slot := intentBucketHash(b) & mask; ; slot = (slot + 1) & mask {
			raw := s.table[slot]
			if raw == 0 {
				return false
			}
			if s.overflow[raw-1] == b {
				return true
			}
		}
	}
	for i := 0; i < s.n; i++ {
		if s.inline[i] == b {
			return true
		}
	}
	return false
}

func (s *intentBucketSet) growTable(minEntries int) {
	size := 32
	for size < minEntries*2 {
		size <<= 1
	}
	if cap(s.table) >= size {
		s.table = s.table[:size]
		clear(s.table)
	} else {
		s.table = make([]uint32, size)
	}
	mask := uint32(size - 1)
	for i, v := range s.overflow {
		slot := intentBucketHash(v) & mask
		for s.table[slot] != 0 {
			slot = (slot + 1) & mask
		}
		s.table[slot] = uint32(i) + 1
	}
}

func (s *intentBucketSet) add(b uint32) {
	if len(s.overflow) > 0 {
		if len(s.overflow)*2 >= len(s.table) {
			s.growTable(len(s.overflow) + 1)
		}
		mask := uint32(len(s.table) - 1)
		for slot := intentBucketHash(b) & mask; ; slot = (slot + 1) & mask {
			raw := s.table[slot]
			if raw == 0 {
				idx := len(s.overflow)
				s.overflow = append(s.overflow, b)
				s.table[slot] = uint32(idx) + 1
				return
			}
			if s.overflow[raw-1] == b {
				return
			}
		}
	}
	for i := 0; i < s.n; i++ {
		if s.inline[i] == b {
			return
		}
	}
	if s.n < len(s.inline) {
		s.inline[s.n] = b
		s.n++
		return
	}
	s.overflow = append(s.overflow[:0], s.inline[:]...)
	s.overflow = append(s.overflow, b)
	s.growTable(len(s.overflow))
}

func (s *intentBucketSet) len() int {
	if len(s.overflow) > 0 {
		return len(s.overflow)
	}
	return s.n
}

func hasWriteIntentKey(intents []distributedtxn.WriteIntent, key []byte) bool {
	for i := range intents {
		if bytes.Equal(intents[i].Key, key) {
			return true
		}
	}
	return false
}

func countWriteIntentKey(intents []distributedtxn.WriteIntent, key []byte) uint32 {
	var n uint32
	for i := range intents {
		if bytes.Equal(intents[i].Key, key) {
			n++
		}
	}
	return n
}

// The returned mutations borrow immutable intent bytes and scratch arenas
// until scratch is reset or returned to its pool. Streamed callers serialize
// before chunk reuse. StageIntents owns the entire batch through resolution.
func (s *ReplicatedShardParticipantStore) buildTargetMutations(
	snap *Snapshot,
	intents []distributedtxn.WriteIntent,
	readKeys [][]byte,
	txnReads *txnReadLog,
	preImages *replicatedPreImages,
	sc *targetMutationScratch,
) ([]replication.RelationMutationBatch, []distributedtxn.IntentScope, uint8, targetMutationBuildMeta, error) {
	if err := txnReads.err(); err != nil {
		return nil, nil, 0, targetMutationBuildMeta{}, err
	}
	if sc == nil {
		sc = &targetMutationScratch{}
	} else {
		sc.reset()
	}
	hasRel := func(rel replication.RelationID) bool {
		for i := range sc.relSlots {
			if sc.relSlots[i].rel == rel {
				return true
			}
		}
		return false
	}
	needScopes := len(intents) + len(readKeys)
	if cap(sc.scopes) < needScopes {
		sc.scopes = make([]distributedtxn.IntentScope, 0, needScopes)
	}
	scopes := sc.scopes[:0]
	seenBuckets := &sc.seenBuckets
	checkKeys := readKeys
	if txnReads != nil && !txnReads.noLockedChecks {
		txnReads.forEachLocked(func(key []byte) {
			if len(checkKeys) == len(readKeys) {
				sc.checkKeys = append(sc.checkKeys[:0], readKeys...)
				checkKeys = sc.checkKeys
			}
			start := len(sc.keyArena)
			sc.keyArena = append(sc.keyArena, key...)
			sc.checkKeys = append(sc.checkKeys, sc.keyArena[start:len(sc.keyArena):len(sc.keyArena)])
			checkKeys = sc.checkKeys
		})
	}
	// Only read assertions need relation deduplication. Deletes also
	// need multiplicities before an observed miss can become a check.
	var relKeyBuf [128]byte
	const smallBatchLinearLimit = 8
	trackRelKeys := len(checkKeys) != 0 && len(intents)+len(checkKeys) > smallBatchLinearLimit
	if trackRelKeys {
		sc.seenRelKeys.Reserve(len(intents) + len(checkKeys))
	}
	hasRelKey := func(rel replication.RelationID, key []byte) bool {
		if trackRelKeys {
			return sc.seenRelKeys.Has(appendRelationBatchKey(relKeyBuf[:0], rel, key))
		}
		for i := range sc.relSlots {
			if sc.relSlots[i].rel != rel {
				continue
			}
			for j := range sc.relSlots[i].muts {
				if bytes.Equal(sc.relSlots[i].muts[j].Key, key) {
					return true
				}
			}
			return false
		}
		return false
	}
	trackWriteCounts := false
	if len(intents) > smallBatchLinearLimit {
		for _, intent := range intents {
			if len(checkKeys) != 0 || intent.Op == distributedtxn.WriteOpDelete {
				trackWriteCounts = true
				sc.writeCounts.Reserve(len(intents))
				for _, write := range intents {
					if p, ok := sc.writeCounts.GetPtr(write.Key); ok {
						*p++
					} else {
						sc.writeCounts.Put(write.Key, 1)
					}
				}
				break
			}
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
			seenBuckets.add(b32)
			sc.addRelMutation(rel, mut)
			if trackRelKeys {
				sc.seenRelKeys.Add(appendRelationBatchKey(relKeyBuf[:0], rel, mut.Key))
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
			start := len(sc.keyArena)
			nextArena, pkErr := appendDistributedPrimaryKey(sc.keyArena, intent.Value, profile.PrimaryKeys)
			if pkErr != nil {
				return nil, nil, 0, targetMutationBuildMeta{}, pkErr
			}
			sc.keyArena = nextArena
			if len(sc.keyArena) > start {
				orderedKey = sc.keyArena[start:len(sc.keyArena):len(sc.keyArena)]
			}
		}
		if len(orderedKey) == 0 {
			start := len(sc.keyArena)
			sc.keyArena = append(sc.keyArena, raw...)
			orderedKey = sc.keyArena[start:len(sc.keyArena):len(sc.keyArena)]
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
		seenBuckets.add(b32)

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
			} else if hasObs && !obs.found {
				var wc uint32
				if trackWriteCounts {
					wc, _ = sc.writeCounts.Get(intent.Key)
				} else {
					wc = countWriteIntentKey(intents, intent.Key)
				}
				if wc == 1 {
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
		sc.addRelMutation(profile.Relation, mut)
		if trackRelKeys {
			sc.seenRelKeys.Add(appendRelationBatchKey(relKeyBuf[:0], profile.Relation, orderedKey))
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
		useSeenReadMap := len(checkKeys) > smallBatchLinearLimit
		if useSeenReadMap {
			sc.seenReadKeys.Reserve(len(checkKeys))
		}
		for i, rk := range checkKeys {
			if trackWriteCounts {
				if sc.writeCounts.Has(rk) {
					continue
				}
			} else if hasWriteIntentKey(intents, rk) {
				continue
			}
			if useSeenReadMap {
				if !sc.seenReadKeys.Add(rk) {
					continue
				}
			} else {
				dup := false
				for j := 0; j < i; j++ {
					if bytes.Equal(checkKeys[j], rk) {
						dup = true
						break
					}
				}
				if dup {
					continue
				}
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
				if hasRelKey(rel, mut.Key) {
					continue
				}
				candBytes := estimatedMutationWireBytes(mut)
				// No count or byte bound: a target larger than one command is
				// staged as pages, so every check stays atomic.
				var canAdd bool
				canAdd, sc.candScopes = canAddIntentBuckets(scopes, seenBuckets, []uint32{b32}, sc.candScopes)
				if (!hasRel(rel) && len(sc.relSlots) >= replication.MaxRelationsPerBundle) || !canAdd {
					meta.fallbackReadKeys = append(meta.fallbackReadKeys, rk)
					continue
				}
				if !haveBits {
					bucketBits = bits
					haveBits = true
				}
				sc.addRelMutation(rel, mut)
				if trackRelKeys {
					sc.seenRelKeys.Add(appendRelationBatchKey(relKeyBuf[:0], rel, mut.Key))
				}
				scopes = append(scopes, distributedtxn.IntentScope{Start: b32, End: b32 + 1})
				seenBuckets.add(b32)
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
			if hasRelKey(profile.Relation, raw) {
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
			var canAdd bool
			canAdd, sc.candScopes = canAddIntentBuckets(scopes, seenBuckets, []uint32{b32}, sc.candScopes)
			if (!hasRel(profile.Relation) && len(sc.relSlots) >= replication.MaxRelationsPerBundle) || !canAdd {
				meta.fallbackReadKeys = append(meta.fallbackReadKeys, rk)
				continue
			}
			keyStart := len(sc.keyArena)
			sc.keyArena = append(sc.keyArena, raw...)
			mut := replication.Mutation{Kind: replication.MutationCheckAbsent, Key: sc.keyArena[keyStart:len(sc.keyArena):len(sc.keyArena)]}
			if obs.found {
				mut.Kind = replication.MutationCheckDigestEqual
				mut.ExpectedValueLength = obs.length
				mut.ExpectedValueDigest = replication.Digest(obs.hash)
			}
			if !haveBits {
				bucketBits = bits
				haveBits = true
			}
			sc.addRelMutation(profile.Relation, mut)
			if trackRelKeys {
				sc.seenRelKeys.Add(appendRelationBatchKey(relKeyBuf[:0], profile.Relation, raw))
			}
			scopes = append(scopes, distributedtxn.IntentScope{Start: b32, End: b32 + 1})
			seenBuckets.add(b32)
			totalMutations++
			estimatedBytes += estimatedMutationWireBytes(mut)
			meta.hasReadChecks = true
		}
	}

	sc.scopes = scopes
	if len(sc.relSlots) == 0 {
		return nil, nil, 0, meta, nil
	}

	if cap(sc.batches) < len(sc.relSlots) {
		sc.batches = make([]replication.RelationMutationBatch, len(sc.relSlots))
	} else {
		sc.batches = sc.batches[:len(sc.relSlots)]
	}
	batches := sc.batches
	for i := range sc.relSlots {
		muts := sc.relSlots[i].muts
		if len(muts) > 1 {
			slices.SortFunc(muts, func(a, b replication.Mutation) int {
				return bytes.Compare(a.Key, b.Key)
			})
		}
		batches[i] = replication.RelationMutationBatch{
			Relation:  sc.relSlots[i].rel,
			Mutations: muts,
		}
	}
	if len(batches) > 1 {
		slices.SortFunc(batches, func(a, b replication.RelationMutationBatch) int {
			if a.Relation < b.Relation {
				return -1
			}
			if a.Relation > b.Relation {
				return 1
			}
			return 0
		})
	}
	scopes = coalesceIntentScopes(scopes)
	sc.scopes = scopes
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

var participantControlBufPool memlife.Pool[[distributedtxn.MaxSingleTargetControlBytes]byte]

func (s *ReplicatedShardParticipantStore) encodeTargetCommand(
	route ReplicatedRoute,
	control distributedtxn.ReplicatedCommand,
	batches []replication.RelationMutationBatch,
) ([]byte, error) {
	var controlDst []byte
	var pooled *([distributedtxn.MaxSingleTargetControlBytes]byte)
	if size, sizeErr := distributedtxn.ReplicatedCommandSize(control); sizeErr == nil && size <= distributedtxn.MaxSingleTargetControlBytes {
		pooled = participantControlBufPool.Get()
		controlDst = pooled[:0]
		defer participantControlBufPool.Put(pooled)
	}
	controlBytes, err := distributedtxn.AppendReplicatedCommand(controlDst, control)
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
