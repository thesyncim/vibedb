package gateway

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/spill"
)

// streamChunkIntents is how many writes or read keys a streamed stage or
// validation holds in memory at once. A group no larger than one chunk
// takes the materialized path.
const streamChunkIntents = replicatedstate.MaxDistinctMutations

var (
	_ distributedtxn.WriteSetStager      = (*ReplicatedShardParticipantStore)(nil)
	_ distributedtxn.SingleGroupCapacity = (*ReplicatedShardParticipantStore)(nil)
)

// SingleGroupCapacity implements distributedtxn.SingleGroupCapacity: a
// one-phase target is one command.
func (s *ReplicatedShardParticipantStore) SingleGroupCapacity() int {
	return replicatedstate.MaxDistinctMutations
}

// StageWriteSet implements distributedtxn.WriteSetStager. A write set of
// one chunk or less stages as before. A larger one streams: each chunk is
// checked and built into pages that go to a scratch file, so the write set,
// its pre-images and its pages are never all in memory, and then the pages
// are staged from the file.
func (s *ReplicatedShardParticipantStore) StageWriteSet(
	ctx context.Context,
	groupID uint64,
	txnID uint64,
	readTS hlc.Timestamp,
	commitTS hlc.Timestamp,
	writes distributedtxn.WriteSet,
) error {
	if writes.Len() <= streamChunkIntents {
		intents, err := collectWriteSet(writes)
		if err != nil {
			return err
		}
		return s.StageIntents(ctx, groupID, txnID, readTS, commitTS, intents)
	}
	return s.stageStreamed(ctx, groupID, txnID, readTS, commitTS, writes)
}

func collectWriteSet(writes distributedtxn.WriteSet) ([]distributedtxn.WriteIntent, error) {
	var chunk intentChunk
	chunk.intents = make([]distributedtxn.WriteIntent, 0, writes.Len())
	err := writes.Range(func(w distributedtxn.WriteIntent) error {
		chunk.add(w)
		return nil
	})
	if err != nil {
		return nil, err
	}
	chunk.seal()
	return chunk.intents, nil
}

// intentChunk is a reusable bounded batch of cloned writes.
type intentChunk struct {
	intents []distributedtxn.WriteIntent
	arena   []byte
}

func (c *intentChunk) add(w distributedtxn.WriteIntent) {
	start := len(c.arena)
	c.arena = append(c.arena, w.Key...)
	c.arena = append(c.arena, w.Value...)
	keyEnd := start + len(w.Key)
	end := len(c.arena)
	var times *hlc.StatementTimes
	if w.Times != nil {
		c.arena = append(c.arena, w.Times[:]...)
		times = (*hlc.StatementTimes)(c.arena[end:])
	}
	// The arena may move while the chunk fills; slices are rebuilt below.
	c.intents = append(c.intents, distributedtxn.WriteIntent{
		Op:    w.Op,
		Key:   c.arena[start:keyEnd:keyEnd],
		Value: c.arena[keyEnd:end:end],
		Times: times,
	})
}

// seal rebinds every intent to the final arena.
func (c *intentChunk) seal() {
	off := 0
	for i := range c.intents {
		k, v := len(c.intents[i].Key), len(c.intents[i].Value)
		c.intents[i].Key = c.arena[off : off+k : off+k]
		c.intents[i].Value = c.arena[off+k : off+k+v : off+k+v]
		off += k + v
		if c.intents[i].Times != nil {
			c.intents[i].Times = (*hlc.StatementTimes)(c.arena[off:])
			off += hlc.StatementTimesBytes
		}
	}
}

func (c *intentChunk) reset() {
	clear(c.intents)
	c.intents = c.intents[:0]
	c.arena = c.arena[:0]
}

// spilledPages holds a target's pages in a scratch file, encoded once, so a
// retry or a page-by-page emit sends identical bytes.
type spilledPages struct {
	log   *spill.Log
	refs  []spill.Ref
	chain distributedtxn.Digest
	id    distributedtxn.ID
	buf   []byte
}

func newSpilledPages(file *spill.File, id distributedtxn.ID) *spilledPages {
	return &spilledPages{log: spill.NewLog(file), id: id, chain: distributedtxn.TargetPageChainSeed(id)}
}

func (p *spilledPages) add(page []replication.RelationMutationBatch) error {
	digest, err := replication.TransactionMutationDigest(page)
	if err != nil {
		return err
	}
	p.chain = distributedtxn.AdvanceTargetPageChain(p.chain, uint64(len(p.refs)), digest)
	p.buf = appendPage(p.buf[:0], page)
	ref, err := p.log.Append(p.buf)
	if err != nil {
		return err
	}
	p.refs = append(p.refs, ref)
	return nil
}

func (p *spilledPages) count() uint64 { return uint64(len(p.refs)) }

func (p *spilledPages) root() distributedtxn.Digest {
	return distributedtxn.FinishTargetPageChain(p.chain, p.count())
}

func (p *spilledPages) page(index uint64) ([]replication.RelationMutationBatch, error) {
	return openPage(p.log.Get(p.refs[index]))
}

// appendPage encodes relation batches for the scratch file:
// relation u64, count u32, then per mutation kind u8, key, value (u32
// lengths), expected length u64 and digest.
func appendPage(dst []byte, page []replication.RelationMutationBatch) []byte {
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(page)))
	for _, batch := range page {
		dst = binary.LittleEndian.AppendUint64(dst, uint64(batch.Relation))
		dst = binary.LittleEndian.AppendUint32(dst, uint32(len(batch.Mutations)))
		for _, m := range batch.Mutations {
			dst = append(dst, byte(m.Kind))
			dst = binary.LittleEndian.AppendUint32(dst, uint32(len(m.Key)))
			dst = append(dst, m.Key...)
			dst = binary.LittleEndian.AppendUint32(dst, uint32(len(m.Value)))
			dst = append(dst, m.Value...)
			dst = binary.LittleEndian.AppendUint64(dst, m.ExpectedValueLength)
			dst = append(dst, m.ExpectedValueDigest[:]...)
		}
	}
	return dst
}

var errCorruptSpilledPage = errors.New("gateway: corrupt spilled target page")

// openPage decodes a page; mutation bytes alias src.
func openPage(src []byte) ([]replication.RelationMutationBatch, error) {
	take := func(n int) ([]byte, bool) {
		if n < 0 || len(src) < n {
			return nil, false
		}
		b := src[:n:n]
		src = src[n:]
		return b, true
	}
	u32 := func() (uint32, bool) {
		b, ok := take(4)
		if !ok {
			return 0, false
		}
		return binary.LittleEndian.Uint32(b), true
	}
	u64 := func() (uint64, bool) {
		b, ok := take(8)
		if !ok {
			return 0, false
		}
		return binary.LittleEndian.Uint64(b), true
	}
	n, ok := u32()
	if !ok || n > replication.MaxRelationsPerBundle {
		return nil, errCorruptSpilledPage
	}
	page := make([]replication.RelationMutationBatch, n)
	for i := range page {
		rel, ok1 := u64()
		count, ok2 := u32()
		if !ok1 || !ok2 || count > replicatedstate.MaxDistinctMutations {
			return nil, errCorruptSpilledPage
		}
		page[i].Relation = replication.RelationID(rel)
		page[i].Mutations = make([]replication.Mutation, count)
		for j := range page[i].Mutations {
			m := &page[i].Mutations[j]
			kind, ok := take(1)
			if !ok {
				return nil, errCorruptSpilledPage
			}
			m.Kind = replication.MutationKind(kind[0])
			keyLen, ok := u32()
			if !ok {
				return nil, errCorruptSpilledPage
			}
			if m.Key, ok = take(int(keyLen)); !ok {
				return nil, errCorruptSpilledPage
			}
			valueLen, ok := u32()
			if !ok {
				return nil, errCorruptSpilledPage
			}
			if m.Value, ok = take(int(valueLen)); !ok {
				return nil, errCorruptSpilledPage
			}
			if len(m.Value) == 0 {
				m.Value = nil
			}
			if m.ExpectedValueLength, ok = u64(); !ok {
				return nil, errCorruptSpilledPage
			}
			digest, ok := take(len(m.ExpectedValueDigest))
			if !ok {
				return nil, errCorruptSpilledPage
			}
			copy(m.ExpectedValueDigest[:], digest)
		}
	}
	if len(src) != 0 {
		return nil, errCorruptSpilledPage
	}
	return page, nil
}

// bucketSet records the virtual buckets a target touches; its scopes are
// the set's runs, so it is exact however many writes reach a bucket.
type bucketSet struct {
	bits  uint8
	have  bool
	words []uint64
}

func (b *bucketSet) addScopes(bits uint8, scopes []distributedtxn.IntentScope) error {
	if len(scopes) == 0 {
		return nil
	}
	if !b.have {
		if bits > 24 {
			return ErrReplicatedTransaction
		}
		b.bits, b.have = bits, true
		b.words = make([]uint64, (uint64(1)<<bits+63)/64)
	} else if b.bits != bits {
		return ErrReplicatedTransaction
	}
	limit := uint32(1) << bits
	for _, sc := range scopes {
		if sc.End > limit || sc.Start >= sc.End {
			return ErrReplicatedTransaction
		}
		for v := sc.Start; v < sc.End; v++ {
			b.words[v/64] |= 1 << (v % 64)
		}
	}
	return nil
}

func (b *bucketSet) scopes() []distributedtxn.IntentScope {
	var out []distributedtxn.IntentScope
	n := uint32(len(b.words) * 64)
	for v := uint32(0); v < n; {
		if b.words[v/64] == 0 && v%64 == 0 {
			v += 64
			continue
		}
		if b.words[v/64]&(1<<(v%64)) == 0 {
			v++
			continue
		}
		start := v
		for v < n && b.words[v/64]&(1<<(v%64)) != 0 {
			v++
		}
		out = append(out, distributedtxn.IntentScope{Start: start, End: v})
	}
	return coalesceIntentScopes(out)
}

// refusalSample keeps one write per table and per global index, enough to
// name the relation a data refusal came from.
type refusalSample struct {
	seen    bytemap.Set
	intents []distributedtxn.WriteIntent
}

func (r *refusalSample) add(w distributedtxn.WriteIntent) {
	if base, index, _, ok := DecodeDistributedGlobalIndexKey(w.Key); ok {
		var stack [128]byte
		need := len(base) + 1 + len(index)
		var key []byte
		if need <= len(stack) {
			n := copy(stack[:], base)
			stack[n] = 0
			copy(stack[n+1:], index)
			key = stack[:need]
		} else {
			key = make([]byte, need)
			n := copy(key, base)
			key[n] = 0
			copy(key[n+1:], index)
		}
		if !r.seen.Add(key) {
			return
		}
	} else if table, _, ok := DecodeDistributedKey(w.Key); ok {
		if !r.seen.AddString(table) {
			return
		}
	} else {
		return
	}
	r.intents = append(r.intents, distributedtxn.WriteIntent{Op: w.Op, Key: bytes.Clone(w.Key)})
}

// checkLocalWritesLocked is the lookup half of reserveLocalIntents: a
// streamed target keeps no per-key local state, so it only checks the keys
// this gateway already tracks and the group's commit floor.
func (snap *Snapshot) checkLocalWritesLocked(
	g *replicatedParticipantGroup,
	groupID, txnID uint64,
	readTS hlc.Timestamp,
	intents []distributedtxn.WriteIntent,
) error {
	if readTS.Less(g.commitFloor) {
		return &distributedtxn.WriteConflictError{
			GroupID: groupID, Key: bytes.Clone(intents[0].Key), ConflictTS: g.commitFloor,
		}
	}
	for _, intent := range intents {
		ks := g.lookupKey(intent.Key)
		if ks == nil {
			continue
		}
		if ks.activeIntentTxn != 0 && ks.activeIntentTxn != txnID {
			return &distributedtxn.WriteConflictError{
				GroupID: groupID, Key: bytes.Clone(intent.Key),
				ConflictTxnID: ks.activeIntentTxn, ConflictTS: ks.activeIntentTS,
			}
		}
		if !ks.latestCommitted.IsEmpty() && readTS.Less(ks.latestCommitted) {
			if uqErr := snap.checkLocalUniqueGlobalIndexConflict(g, ks, txnID, intent); uqErr != nil {
				return uqErr
			}
			return &distributedtxn.WriteConflictError{
				GroupID: groupID, Key: bytes.Clone(intent.Key), ConflictTS: ks.latestCommitted,
			}
		}
	}
	return nil
}

func (s *ReplicatedShardParticipantStore) stageStreamed(
	ctx context.Context,
	groupID uint64,
	txnID uint64,
	readTS hlc.Timestamp,
	commitTS hlc.Timestamp,
	writes distributedtxn.WriteSet,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	authCtx, err := s.withAuthority(ctx)
	if err != nil {
		return err
	}
	g := s.getOrCreateGroup(groupID)
	unstaged := func() {
		g.mu.Lock()
		g.stagedTxns[txnID] = &replicatedStagedTxn{txnID: txnID, stagedRPC: false}
		g.mu.Unlock()
	}
	snap := s.catalog.Current()
	if snap == nil {
		unstaged()
		return ErrNoCatalog
	}
	route, err := s.resolveRoute(snap, groupID)
	if err != nil {
		unstaged()
		return err
	}
	file, err := spill.Create(s.scratchDir)
	if err != nil {
		unstaged()
		return err
	}
	defer file.Close()
	id := s.deriveTxnID(txnID)
	pages := newSpilledPages(file, id)

	var (
		buckets       bucketSet
		sample        refusalSample
		firstKey      []byte
		observedAbsnt bool
		chunk         intentChunk
	)
	// Locked keys are checked once, below, not with every chunk.
	g.mu.Lock()
	reads, _ := g.txnReads.get(txnID)
	if reads != nil {
		reads.noLockedChecks = true
	}
	g.mu.Unlock()
	defer func() {
		if reads != nil {
			g.mu.Lock()
			reads.noLockedChecks = false
			g.mu.Unlock()
		}
	}()
	flush := func() error {
		if len(chunk.intents) == 0 {
			return nil
		}
		chunk.seal()
		intents := chunk.intents
		if firstKey == nil {
			firstKey = bytes.Clone(intents[0].Key)
		}
		for _, intent := range intents {
			sample.add(intent)
		}
		// The build pass (pre-images, encoding) runs before any page is
		// sent; renew the lease from it too.
		s.RenewTxnRecordIfDue(ctx, id)
		g.mu.Lock()
		err := snap.checkLocalWritesLocked(g, groupID, txnID, readTS, intents)
		g.markTxnWritesLocked(txnID, intents)
		if reads != nil {
			// A long stage must not look idle to the stale-read sweeper.
			reads.lastAccess = s.nowNano()
		}
		g.mu.Unlock()
		if err != nil {
			return err
		}
		preImages := s.capturePreImages(authCtx, groupID, txnID, g, intents)
		g.mu.RLock()
		for _, intent := range intents {
			obs, hasObs := g.txnReadLocked(txnID, intent.Key)
			if !hasObs {
				continue
			}
			if pre, hasPre := preImages.get(intent.Key); hasPre && !obs.matches(pre.found, pre.value) {
				g.mu.RUnlock()
				if uqErr := snap.checkPreImageUniqueGlobalIndexConflict(intent, obs, pre); uqErr != nil {
					return uqErr
				}
				return &distributedtxn.WriteConflictError{
					GroupID: groupID, Key: bytes.Clone(intent.Key), ConflictTS: commitTS,
				}
			}
		}
		g.mu.RUnlock()
		mutScratch := targetMutationScratchPool.Get()
		defer targetMutationScratchPool.Put(mutScratch)
		batches, scopes, bits, meta, err := s.buildTargetMutations(snap, intents, nil, reads, preImages, mutScratch)
		if err != nil {
			return err
		}
		if len(meta.fallbackReadKeys) > 0 {
			if err := s.validateFallbackReadKeys(authCtx, groupID, meta.fallbackReadKeys, reads); err != nil {
				return err
			}
		}
		observedAbsnt = observedAbsnt || meta.hasObservedAbsentPut
		if err := buckets.addScopes(bits, scopes); err != nil {
			return err
		}
		chunkPages, err := splitTargetPages(batches)
		if err != nil {
			return err
		}
		for _, page := range chunkPages {
			if err := pages.add(page); err != nil {
				return err
			}
		}
		chunk.reset()
		return nil
	}
	err = writes.Range(func(w distributedtxn.WriteIntent) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		chunk.add(w)
		if len(chunk.intents) == streamChunkIntents {
			return flush()
		}
		return nil
	})
	if err == nil {
		err = flush()
	}
	if err == nil && reads != nil {
		// A locked key this target writes is checked by its write; every
		// other one gets a check of its own.
		var keys [][]byte
		flushChecks := func() error {
			if len(keys) == 0 {
				return nil
			}
			mutScratch := targetMutationScratchPool.Get()
			defer targetMutationScratchPool.Put(mutScratch)
			batches, scopes, bits, meta, err := s.buildTargetMutations(snap, nil, keys, reads, nil, mutScratch)
			if err != nil {
				return err
			}
			if len(meta.fallbackReadKeys) > 0 {
				if err := s.validateFallbackReadKeys(authCtx, groupID, meta.fallbackReadKeys, reads); err != nil {
					return err
				}
			}
			if err := buckets.addScopes(bits, scopes); err != nil {
				return err
			}
			chunkPages, err := splitTargetPages(batches)
			if err != nil {
				return err
			}
			for _, page := range chunkPages {
				if err := pages.add(page); err != nil {
					return err
				}
			}
			keys = keys[:0]
			return nil
		}
		reads.forEachLocked(func(key []byte) {
			if err != nil || writes.Has(key) {
				return
			}
			keys = append(keys, bytes.Clone(key))
			if len(keys) == streamChunkIntents {
				err = flushChecks()
			}
		})
		if err == nil {
			err = flushChecks()
		}
		if err == nil {
			err = reads.err()
		}
	}
	if err != nil {
		unstaged()
		return err
	}
	if pages.count() < 2 {
		// The write set fits one command after all: stage it unpaged.
		intents, err := collectWriteSet(writes)
		if err != nil {
			unstaged()
			return err
		}
		return s.StageIntents(ctx, groupID, txnID, readTS, commitTS, intents)
	}

	s.RenewTxnRecordIfDue(ctx, id)
	coordinator, err := s.targetCoordinator(snap, id, route, groupID)
	if err != nil {
		unstaged()
		return err
	}
	control := distributedtxn.ReplicatedCommand{
		Role:               distributedtxn.ReplicatedRoleTarget,
		Operation:          distributedtxn.ReplicatedStagePrepareTarget,
		ID:                 id,
		PayloadKind:        distributedtxn.ReplicatedPayloadTargetStage,
		ControllerEpoch:    1,
		ExecutionPinDigest: s.deriveExecutionPinDigest(id),
		Target: distributedtxn.TransactionTargetStage{
			CoordinatorGroup:            distributedtxn.ID(coordinator.Group.GroupID),
			CoordinatorShardIncarnation: distributedtxn.ID(coordinator.Group.ShardIncarnation),
			CoordinatorAllocation:       coordinator.AllocationGeneration,
			BucketBits:                  buckets.bits,
			IntentScopes:                buckets.scopes(),
			MutationDigest:              pages.root(),
		},
	}
	var (
		code     uint32
		vote     replicatedstate.TransactionCompletionResult
		progress pagedTargetProgress
		stageErr error
	)
	for attempt := 0; ; attempt++ {
		control.BeginWall = s.txnCreationBegin(id, commitTS)
		code, vote, progress, stageErr = s.stagePagedTarget(authCtx, snap, groupID, control, pages.count(), pages.page)
		if stageErr != nil || code != replicatedstate.ResultTransactionReclaimed || attempt == defaultMaxRetries {
			break
		}
		// Page 0 was refused by the group's reclaim floor and wrote nothing:
		// a staging transaction raises its begin and stages again.
		reissue, settleErr := s.settleReclaimedCreation(ctx, id, vote.Timestamp.WallTime, groupID, firstKey)
		if !reissue {
			unstaged()
			return settleErr
		}
	}
	retain := func(prepareTS hlc.Timestamp) {
		g.mu.Lock()
		g.stagedTxns[txnID] = &replicatedStagedTxn{
			txnID: txnID, commitTS: commitTS, stagedRPC: true,
			paged: true, streamed: true, progress: progress, prepareTS: prepareTS,
		}
		g.mu.Unlock()
	}
	abortPages := func() error {
		_, err := s.resolvePagedTarget(authCtx, snap, groupID, pagedResolveBase(control), false, &progress)
		return err
	}
	if stageErr != nil {
		if isReplicatedRowLockRefusal(stageErr) || isReplicatedWriteConflictRefusal(stageErr) {
			if abortErr := abortPages(); abortErr != nil {
				retain(hlc.Timestamp{})
				return errors.Join(stageErr, abortErr)
			}
			unstaged()
			if isReplicatedRowLockRefusal(stageErr) {
				return mapReplicatedRowLockError(stageErr)
			}
			return &distributedtxn.WriteConflictError{GroupID: groupID, Key: firstKey, ConflictTS: commitTS}
		}
		// Ambiguous: pages may be durable, so ResolveIntent(abort) runs the
		// paged abort.
		retain(hlc.Timestamp{})
		return stageErr
	}
	if code == replicatedstate.ResultApplied {
		retain(vote.Timestamp)
		return nil
	}
	if abortErr := abortPages(); abortErr != nil {
		retain(hlc.Timestamp{})
		return abortErr
	}
	unstaged()
	switch code {
	case replicatedstate.ResultIntentBusy,
		replicatedstate.ResultIndexConflict,
		replicatedstate.ResultTransactionConflict:
		return &distributedtxn.WriteConflictError{GroupID: groupID, Key: firstKey, ConflictTS: commitTS}
	case replicatedstate.ResultTransactionReclaimed:
		return distributedtxn.ErrSerializationFailure
	case replicatedstate.ResultKeyExists:
		if observedAbsnt {
			return &distributedtxn.WriteConflictError{GroupID: groupID, Key: firstKey, ConflictTS: commitTS}
		}
		return replicatedParticipantDataRefusal(code)
	case replicatedstate.ResultUniqueIndexViolation,
		replicatedstate.ResultNotNullViolation, replicatedstate.ResultTypeViolation:
		return replicatedParticipantDataRefusalForIntents(code, snap, sample.intents)
	default:
		return fmt.Errorf("%w: unexpected stage result code %d", ErrReplicatedTransaction, code)
	}
}

// ValidateReadSet implements distributedtxn.WriteSetStager. A read set of
// one chunk or less validates as before; a larger one validates chunk by
// chunk under one sequence of check-only command identities.
func (s *ReplicatedShardParticipantStore) ValidateReadSet(
	ctx context.Context,
	groupID uint64,
	txnID uint64,
	readTS hlc.Timestamp,
	commitTS hlc.Timestamp,
	reads distributedtxn.KeySet,
) error {
	if reads.Len() <= streamChunkIntents {
		keys := make([][]byte, 0, reads.Len())
		if err := reads.Range(func(k []byte) error {
			keys = append(keys, bytes.Clone(k))
			return nil
		}); err != nil {
			return err
		}
		return s.ValidateReads(ctx, groupID, txnID, readTS, commitTS, keys)
	}
	g := s.getOrCreateGroup(groupID)
	defer func() {
		g.mu.Lock()
		g.clearTxnReadsLocked(txnID)
		g.mu.Unlock()
	}()
	authCtx, err := s.withAuthority(ctx)
	if err != nil {
		return err
	}
	baseID := s.deriveReadValidateTxnID(txnID)
	recordID := s.deriveTxnID(txnID)
	var (
		chunk   [][]byte
		arena   []byte
		applied int
	)
	flush := func() error {
		if len(chunk) == 0 {
			return nil
		}
		off := 0
		for i := range chunk {
			n := len(chunk[i])
			chunk[i] = arena[off : off+n : off+n]
			off += n
		}
		s.RenewTxnRecordIfDue(ctx, recordID)
		n, err := s.validateReadChunk(authCtx, g, groupID, txnID, readTS, commitTS, chunk, baseID, applied)
		applied += n
		chunk, arena = chunk[:0], arena[:0]
		return err
	}
	err = reads.Range(func(k []byte) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		arena = append(arena, k...)
		chunk = append(chunk, k[:len(k):len(k)])
		if len(chunk) == streamChunkIntents {
			return flush()
		}
		return nil
	})
	if err == nil {
		err = flush()
	}
	return err
}

// validateReadChunk validates one chunk of read keys and reports how many
// check-only commands it applied; their identities continue from first.
func (s *ReplicatedShardParticipantStore) validateReadChunk(
	authCtx context.Context,
	g *replicatedParticipantGroup,
	groupID, txnID uint64,
	readTS, commitTS hlc.Timestamp,
	keys [][]byte,
	baseID distributedtxn.ID,
	first int,
) (int, error) {
	var remote [][]byte
	g.mu.Lock()
	if readTS.Less(g.commitFloor) {
		g.mu.Unlock()
		return 0, distributedtxn.ErrSerializationFailure
	}
	for _, key := range keys {
		if ks := g.lookupKey(key); ks != nil {
			if ks.activeIntentTxn != 0 && ks.activeIntentTxn != txnID {
				g.mu.Unlock()
				return 0, distributedtxn.ErrSerializationFailure
			}
			if !ks.latestCommitted.IsEmpty() && readTS.Less(ks.latestCommitted) {
				g.mu.Unlock()
				return 0, distributedtxn.ErrSerializationFailure
			}
			if ks.activeIntentTxn == txnID {
				continue
			}
		}
		remote = append(remote, key)
	}
	reads, _ := g.txnReads.get(txnID)
	if reads != nil {
		reads.lastAccess = s.nowNano()
	}
	g.mu.Unlock()
	if len(remote) == 0 {
		return 0, nil
	}
	snap := s.catalog.Current()
	if snap == nil {
		return 0, ErrNoCatalog
	}
	validated := 0
	mutScratch := targetMutationScratchPool.Get()
	defer targetMutationScratchPool.Put(mutScratch)
	for attempt := 0; attempt <= defaultMaxRetries; attempt++ {
		route, err := s.resolveRoute(snap, groupID)
		if err != nil {
			return validated, err
		}
		batches, scopes, bits, meta, err := s.buildTargetMutations(snap, nil, remote, reads, nil, mutScratch)
		if err != nil {
			return validated, err
		}
		if len(meta.fallbackReadKeys) > 0 {
			if err := s.validateFallbackReadKeys(authCtx, groupID, meta.fallbackReadKeys, reads); err != nil {
				return validated, err
			}
		}
		if len(batches) == 0 {
			return validated, nil
		}
		chunkPages, err := splitTargetPages(batches)
		if err != nil {
			return validated, err
		}
		refreshed := false
		for ; validated < len(chunkPages); validated++ {
			if first+validated == math.MaxInt {
				return validated, ErrReplicatedTransaction
			}
			retry, err := s.validateReadPage(authCtx, &snap, groupID, route, s.deriveTxnID(txnID), baseID, first+validated, commitTS, scopes, bits, chunkPages[validated], nil)
			if err != nil {
				return validated, err
			}
			if retry {
				refreshed = true
				break
			}
		}
		if !refreshed {
			return validated, nil
		}
	}
	return validated, ErrStaleGeneration
}
