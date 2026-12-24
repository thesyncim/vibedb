// Package replication implements deterministic cross-shard sequencing and
// compact binary replication batch envelopes.
package replication

import (
	"encoding/binary"
	"errors"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"hash/crc32"
	"math/bits"
	"sync"
)

const (
	// detBatchMagic identifies the VDSQ deterministic cross-shard batch envelope.
	detBatchMagic = "VDSQ"

	detHeaderSize = 24
	detTxHdrSize  = 20
	detOpSize     = 24
	detCRCSize    = 4

	detMaxBatchTxs = 1 << 16
	detMaxBatchOps = 1 << 20

	detSlotEmpty uint8 = 0
	detSlotLive  uint8 = 1
	detSlotTomb  uint8 = 2
)

var detCRC32Table = crc32c.Table

// Fail-closed validation errors returned by VDSQ decoding and execution.
var (
	ErrDetTruncated     = errors.New("vdsq: truncated envelope")
	ErrDetTrailingBytes = errors.New("vdsq: trailing bytes")
	ErrDetBadMagic      = errors.New("vdsq: invalid magic")
	ErrDetBadFlags      = errors.New("vdsq: unsupported flags")
	ErrDetBadCRC        = errors.New("vdsq: crc32c mismatch")
	ErrDetBadLayout     = errors.New("vdsq: invalid batch layout")
	ErrDetBadOrder      = errors.New("vdsq: non-monotonic sequence number")
	ErrDetBadShard      = errors.New("vdsq: shard index out of range")
	ErrDetShardFull     = errors.New("vdsq: shard capacity exhausted")
)

// DetTxKind identifies the deterministic transaction semantics applied across shards.
type DetTxKind uint32

const (
	DetTxPut            DetTxKind = 1
	DetTxConditionalPut DetTxKind = 2
	DetTxTransfer       DetTxKind = 3
	DetTxDelete         DetTxKind = 4
)

// DetOpKind identifies a single deterministic shard operation.
type DetOpKind uint8

const (
	DetOpRead   DetOpKind = 1
	DetOpWrite  DetOpKind = 2
	DetOpAdd    DetOpKind = 3
	DetOpSub    DetOpKind = 4
	DetOpDelete DetOpKind = 5
)

// DetTxOutcome records the deterministic execution outcome for a transaction.
type DetTxOutcome uint8

const (
	DetOutcomeCommit            DetTxOutcome = 1
	DetOutcomeAbortPrecondition DetTxOutcome = 2
	DetOutcomeAbortInsufficient DetTxOutcome = 3
	DetOutcomeAbortMissing      DetTxOutcome = 4
)

// DetOp describes one shard-scoped operation belonging to a transaction.
type DetOp struct {
	Shard uint32
	Kind  DetOpKind
	Key   uint64
	Val   uint64
}

// DetTxHeader describes one sequenced transaction inside a DetBatch.
// Its operations occupy Ops[OpOffset : OpOffset+OpCount].
type DetTxHeader struct {
	Seq         uint32
	OpOffset    uint32
	OpCount     uint32
	Kind        DetTxKind
	ExpectedVal uint64
}

// DetBatch holds a sealed, globally ordered epoch of multi-shard transactions.
// Callers reuse DetBatch instances via Reset to avoid heap allocations.
type DetBatch struct {
	Epoch uint64
	Txs   []DetTxHeader
	Ops   []DetOp
}

// Reset clears transactions and operations while retaining slice capacities.
func (b *DetBatch) Reset() {
	b.Epoch = 0
	b.Txs = b.Txs[:0]
	b.Ops = b.Ops[:0]
}

// EncodeDetBatchInto appends the VDSQ Castagnoli CRC32C binary envelope for b
// onto dst without allocating when dst has sufficient capacity.
func EncodeDetBatchInto(dst []byte, b *DetBatch) ([]byte, error) {
	if len(b.Txs) > detMaxBatchTxs || len(b.Ops) > detMaxBatchOps {
		return dst, ErrDetBadLayout
	}
	var prevSeq uint32
	totalOps := 0
	for i := range b.Txs {
		tx := b.Txs[i]
		if i > 0 && tx.Seq <= prevSeq {
			return dst, ErrDetBadOrder
		}
		if tx.OpCount == 0 || !validDetTxKind(tx.Kind) {
			return dst, ErrDetBadLayout
		}
		if uint64(tx.OpOffset)+uint64(tx.OpCount) > uint64(len(b.Ops)) {
			return dst, ErrDetBadLayout
		}
		if uint64(tx.OpOffset) != uint64(totalOps) {
			return dst, ErrDetBadLayout
		}
		for j := range int(tx.OpCount) {
			if !validDetOpKind(b.Ops[int(tx.OpOffset)+j].Kind) {
				return dst, ErrDetBadLayout
			}
		}
		prevSeq = tx.Seq
		totalOps += int(tx.OpCount)
	}
	if totalOps != len(b.Ops) {
		return dst, ErrDetBadLayout
	}

	need := detHeaderSize + len(b.Txs)*detTxHdrSize + len(b.Ops)*detOpSize + detCRCSize
	start := len(dst)
	if cap(dst)-start < need {
		grown := make([]byte, start+need)
		copy(grown, dst)
		dst = grown
	} else {
		dst = dst[:start+need]
	}

	buf := dst[start:]
	copy(buf[0:4], detBatchMagic)
	binary.LittleEndian.PutUint64(buf[4:12], b.Epoch)
	binary.LittleEndian.PutUint32(buf[12:16], uint32(len(b.Txs)))
	binary.LittleEndian.PutUint32(buf[16:20], uint32(len(b.Ops)))
	binary.LittleEndian.PutUint32(buf[20:24], 0) // reserved flags

	off := detHeaderSize
	for i := range b.Txs {
		tx := b.Txs[i]
		binary.LittleEndian.PutUint32(buf[off:off+4], tx.Seq)
		binary.LittleEndian.PutUint32(buf[off+4:off+8], tx.OpCount)
		binary.LittleEndian.PutUint32(buf[off+8:off+12], uint32(tx.Kind))
		binary.LittleEndian.PutUint64(buf[off+12:off+20], tx.ExpectedVal)
		off += detTxHdrSize

		for j := range int(tx.OpCount) {
			op := b.Ops[int(tx.OpOffset)+j]
			binary.LittleEndian.PutUint32(buf[off:off+4], op.Shard)
			buf[off+4] = byte(op.Kind)
			buf[off+5] = 0
			buf[off+6] = 0
			buf[off+7] = 0
			binary.LittleEndian.PutUint64(buf[off+8:off+16], op.Key)
			binary.LittleEndian.PutUint64(buf[off+16:off+24], op.Val)
			off += detOpSize
		}
	}

	sum := crc32.Checksum(buf[:off], detCRC32Table)
	binary.LittleEndian.PutUint32(buf[off:off+detCRCSize], sum)
	return dst, nil
}

// DecodeDetBatchInto validates and decodes a VDSQ binary envelope into dst.
// Validation is strictly fail-closed: truncation, trailing bytes, bad magic,
// nonzero flags/padding, CRC32C mismatch, unknown kinds, or non-monotonic
// sequence numbers all return an error without exposing partial results.
func DecodeDetBatchInto(dst *DetBatch, src []byte) error {
	dst.Reset()
	if len(src) < detHeaderSize+detCRCSize {
		return ErrDetTruncated
	}
	if string(src[0:4]) != detBatchMagic {
		return ErrDetBadMagic
	}
	epoch := binary.LittleEndian.Uint64(src[4:12])
	txCount := binary.LittleEndian.Uint32(src[12:16])
	opCount := binary.LittleEndian.Uint32(src[16:20])
	flags := binary.LittleEndian.Uint32(src[20:24])
	if flags != 0 {
		return ErrDetBadFlags
	}
	if txCount > detMaxBatchTxs || opCount > detMaxBatchOps {
		return ErrDetBadLayout
	}
	expectedLen := uint64(detHeaderSize) + uint64(txCount)*detTxHdrSize + uint64(opCount)*detOpSize + detCRCSize
	if uint64(len(src)) < expectedLen {
		return ErrDetTruncated
	}
	if uint64(len(src)) > expectedLen {
		return ErrDetTrailingBytes
	}

	payloadEnd := len(src) - detCRCSize
	wantCRC := binary.LittleEndian.Uint32(src[payloadEnd:])
	if crc32.Checksum(src[:payloadEnd], detCRC32Table) != wantCRC {
		return ErrDetBadCRC
	}

	if cap(dst.Txs) < int(txCount) {
		dst.Txs = make([]DetTxHeader, 0, txCount)
	}
	if cap(dst.Ops) < int(opCount) {
		dst.Ops = make([]DetOp, 0, opCount)
	}

	off := detHeaderSize
	var prevSeq uint32
	var seenOps uint32
	for i := range int(txCount) {
		if off+detTxHdrSize > payloadEnd {
			dst.Reset()
			return ErrDetTruncated
		}
		seq := binary.LittleEndian.Uint32(src[off : off+4])
		nOps := binary.LittleEndian.Uint32(src[off+4 : off+8])
		kind := DetTxKind(binary.LittleEndian.Uint32(src[off+8 : off+12]))
		expVal := binary.LittleEndian.Uint64(src[off+12 : off+20])
		off += detTxHdrSize

		if i > 0 && seq <= prevSeq {
			dst.Reset()
			return ErrDetBadOrder
		}
		if nOps == 0 || !validDetTxKind(kind) {
			dst.Reset()
			return ErrDetBadLayout
		}
		if uint64(seenOps)+uint64(nOps) > uint64(opCount) {
			dst.Reset()
			return ErrDetBadLayout
		}
		prevSeq = seq

		txOff := seenOps
		for range int(nOps) {
			if off+detOpSize > payloadEnd {
				dst.Reset()
				return ErrDetTruncated
			}
			shard := binary.LittleEndian.Uint32(src[off : off+4])
			opKind := DetOpKind(src[off+4])
			if src[off+5] != 0 || src[off+6] != 0 || src[off+7] != 0 {
				dst.Reset()
				return ErrDetBadLayout
			}
			if !validDetOpKind(opKind) {
				dst.Reset()
				return ErrDetBadLayout
			}
			key := binary.LittleEndian.Uint64(src[off+8 : off+16])
			val := binary.LittleEndian.Uint64(src[off+16 : off+24])
			off += detOpSize

			dst.Ops = append(dst.Ops, DetOp{Shard: shard, Kind: opKind, Key: key, Val: val})
			seenOps++
		}
		dst.Txs = append(dst.Txs, DetTxHeader{
			Seq:         seq,
			OpOffset:    txOff,
			OpCount:     nOps,
			Kind:        kind,
			ExpectedVal: expVal,
		})
	}
	if seenOps != opCount || off != payloadEnd {
		dst.Reset()
		return ErrDetBadLayout
	}
	dst.Epoch = epoch
	return nil
}

func validDetTxKind(k DetTxKind) bool {
	return k >= DetTxPut && k <= DetTxDelete
}

func validDetOpKind(k DetOpKind) bool {
	return k >= DetOpRead && k <= DetOpDelete
}

// DetSequencer orders incoming multi-shard transactions into monotonic
// (epoch, seq) batches prior to execution so shards execute in a single
// round-trip without 2PC prepare stalls or distributed deadlocks.
// Thread-safe for concurrent Submit and SealBatchInto calls.
type DetSequencer struct {
	mu      sync.Mutex
	epoch   uint64
	nextSeq uint32
	txs     []DetTxHeader
	ops     []DetOp
}

// NewDetSequencer creates a sequencer starting at epoch 1 with pre-sized buffers.
func NewDetSequencer(txHint, opHint int) *DetSequencer {
	if txHint < 16 {
		txHint = 16
	}
	if opHint < 32 {
		opHint = 32
	}
	return &DetSequencer{
		epoch:   1,
		nextSeq: 1,
		txs:     make([]DetTxHeader, 0, txHint),
		ops:     make([]DetOp, 0, opHint),
	}
}

// Submit assigns the next deterministic (epoch, seq) slot to a transaction and
// appends its operations to the current epoch batch.
func (s *DetSequencer) Submit(kind DetTxKind, expectedVal uint64, ops []DetOp) (epoch uint64, seq uint32, err error) {
	if len(ops) == 0 || !validDetTxKind(kind) {
		return 0, 0, ErrDetBadLayout
	}
	for i := range ops {
		if !validDetOpKind(ops[i].Kind) {
			return 0, 0, ErrDetBadLayout
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.txs) >= detMaxBatchTxs || len(s.ops)+len(ops) > detMaxBatchOps {
		return 0, 0, ErrDetBadLayout
	}
	seq = s.nextSeq
	s.nextSeq++
	opOff := uint32(len(s.ops))
	s.ops = append(s.ops, ops...)
	s.txs = append(s.txs, DetTxHeader{
		Seq:         seq,
		OpOffset:    opOff,
		OpCount:     uint32(len(ops)),
		Kind:        kind,
		ExpectedVal: expectedVal,
	})
	return s.epoch, seq, nil
}

// SealBatchInto moves the pending transactions for the current epoch into dst,
// advances the epoch counter, and resets sequence numbering while retaining
// internal capacities (0 allocs warm).
func (s *DetSequencer) SealBatchInto(dst *DetBatch) (epoch uint64, txCount int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	dst.Reset()
	dst.Epoch = s.epoch
	if cap(dst.Txs) < len(s.txs) {
		dst.Txs = make([]DetTxHeader, len(s.txs))
	} else {
		dst.Txs = dst.Txs[:len(s.txs)]
	}
	copy(dst.Txs, s.txs)
	if cap(dst.Ops) < len(s.ops) {
		dst.Ops = make([]DetOp, len(s.ops))
	} else {
		dst.Ops = dst.Ops[:len(s.ops)]
	}
	copy(dst.Ops, s.ops)

	epoch = s.epoch
	txCount = len(s.txs)
	s.epoch++
	s.nextSeq = 1
	s.txs = s.txs[:0]
	s.ops = s.ops[:0]
	return epoch, txCount
}

type detSlot struct {
	key   uint64
	val   uint64
	state uint8
}

// DetShard holds one pointer-free deterministic key-value shard partition.
type DetShard struct {
	slots []detSlot
	mask  uint64
	live  int
}

func initDetShard(sh *DetShard, capacity int) {
	if capacity < 16 {
		capacity = 16
	}
	size := 1 << bits.Len(uint(capacity*2-1))
	sh.slots = make([]detSlot, size)
	sh.mask = uint64(size - 1)
}

func detHashKey(k uint64) uint64 {
	k ^= k >> 30
	k *= 0xbf58476d1ce4e5b9
	k ^= k >> 27
	k *= 0x94d049bb133111eb
	k ^= k >> 31
	return k
}

func (sh *DetShard) get(key uint64) (uint64, bool) {
	pos := detHashKey(key) & sh.mask
	for range len(sh.slots) {
		sl := sh.slots[pos]
		if sl.state == detSlotEmpty {
			return 0, false
		}
		if sl.state == detSlotLive && sl.key == key {
			return sl.val, true
		}
		pos = (pos + 1) & sh.mask
	}
	return 0, false
}

func (sh *DetShard) put(key, val uint64) error {
	pos := detHashKey(key) & sh.mask
	firstTomb := -1
	for range len(sh.slots) {
		sl := &sh.slots[pos]
		if sl.state == detSlotEmpty {
			target := int(pos)
			if firstTomb >= 0 {
				target = firstTomb
			}
			sh.slots[target] = detSlot{key: key, val: val, state: detSlotLive}
			sh.live++
			return nil
		}
		if sl.state == detSlotLive && sl.key == key {
			sl.val = val
			return nil
		}
		if sl.state == detSlotTomb && firstTomb < 0 {
			firstTomb = int(pos)
		}
		pos = (pos + 1) & sh.mask
	}
	if firstTomb >= 0 {
		sh.slots[firstTomb] = detSlot{key: key, val: val, state: detSlotLive}
		sh.live++
		return nil
	}
	return ErrDetShardFull
}

func (sh *DetShard) del(key uint64) bool {
	pos := detHashKey(key) & sh.mask
	for range len(sh.slots) {
		sl := &sh.slots[pos]
		if sl.state == detSlotEmpty {
			return false
		}
		if sl.state == detSlotLive && sl.key == key {
			sl.state = detSlotTomb
			sl.val = 0
			sh.live--
			return true
		}
		pos = (pos + 1) & sh.mask
	}
	return false
}

// DetExecResult stores deterministic per-transaction outcomes and metrics
// from executing one sealed VDSQ batch.
type DetExecResult struct {
	Outcomes   []DetTxOutcome
	Committed  int
	Aborted    int
	RoundTrips int
}

// Reset clears outcome entries while preserving slice capacity.
func (r *DetExecResult) Reset() {
	r.Outcomes = r.Outcomes[:0]
	r.Committed = 0
	r.Aborted = 0
	r.RoundTrips = 0
}

// DetShardCluster models a replica's set of deterministic shards.
// Applying identical sealed VDSQ batches yields bit-for-bit identical outcomes
// and shard states across all replicas in a single round-trip.
type DetShardCluster struct {
	shards []DetShard
}

// NewDetShardCluster allocates numShards independent flat shards.
func NewDetShardCluster(numShards, capPerShard int) *DetShardCluster {
	if numShards < 1 {
		numShards = 1
	}
	c := &DetShardCluster{shards: make([]DetShard, numShards)}
	for i := range c.shards {
		initDetShard(&c.shards[i], capPerShard)
	}
	return c
}

// Get reads key directly from shardIdx.
func (c *DetShardCluster) Get(shardIdx uint32, key uint64) (uint64, bool) {
	if int(shardIdx) >= len(c.shards) {
		return 0, false
	}
	return c.shards[shardIdx].get(key)
}

// Seed writes key directly to shardIdx during test or snapshot initialization.
func (c *DetShardCluster) Seed(shardIdx uint32, key, val uint64) error {
	if int(shardIdx) >= len(c.shards) {
		return ErrDetBadShard
	}
	return c.shards[shardIdx].put(key, val)
}

// StateDigest computes a deterministic Castagnoli CRC32C digest across all
// live entries in all shards (order-independent within each shard).
func (c *DetShardCluster) StateDigest() uint32 {
	var scratch [16]byte
	var total uint32
	for s := range c.shards {
		var shardXOR uint32
		for i := range c.shards[s].slots {
			sl := c.shards[s].slots[i]
			if sl.state != detSlotLive {
				continue
			}
			binary.LittleEndian.PutUint64(scratch[0:8], sl.key)
			binary.LittleEndian.PutUint64(scratch[8:16], sl.val)
			shardXOR ^= crc32.Checksum(scratch[:], detCRC32Table)
		}
		total = total*31 + shardXOR + uint32(c.shards[s].live)
	}
	return total
}

// ExecuteBatchInto applies batch deterministically in strict (epoch, seq) order
// across all shards in a single logical round-trip (RoundTrips == 1), with zero
// 2PC prepare stalls and zero deadlocks. Warm execution performs 0 allocs.
func (c *DetShardCluster) ExecuteBatchInto(dst *DetExecResult, batch *DetBatch) error {
	dst.Reset()
	if cap(dst.Outcomes) < len(batch.Txs) {
		dst.Outcomes = make([]DetTxOutcome, 0, len(batch.Txs))
	}
	for i := range batch.Txs {
		tx := batch.Txs[i]
		ops := batch.Ops[tx.OpOffset : tx.OpOffset+tx.OpCount]
		for j := range ops {
			if int(ops[j].Shard) >= len(c.shards) {
				return ErrDetBadShard
			}
		}
		outcome, err := c.applyTxDeterministic(tx, ops)
		if err != nil {
			return err
		}
		dst.Outcomes = append(dst.Outcomes, outcome)
		if outcome == DetOutcomeCommit {
			dst.Committed++
		} else {
			dst.Aborted++
		}
	}
	dst.RoundTrips = 1
	return nil
}

func (c *DetShardCluster) applyTxDeterministic(tx DetTxHeader, ops []DetOp) (DetTxOutcome, error) {
	// Precondition validation pass (deterministic read before any state mutation).
	for i := range ops {
		op := ops[i]
		sh := &c.shards[op.Shard]
		switch op.Kind {
		case DetOpSub:
			cur, ok := sh.get(op.Key)
			if !ok {
				return DetOutcomeAbortMissing, nil
			}
			if cur < op.Val {
				return DetOutcomeAbortInsufficient, nil
			}
		case DetOpRead:
			cur, ok := sh.get(op.Key)
			if !ok {
				return DetOutcomeAbortMissing, nil
			}
			if tx.Kind == DetTxConditionalPut && cur != tx.ExpectedVal {
				return DetOutcomeAbortPrecondition, nil
			}
		}
		if tx.Kind == DetTxConditionalPut && op.Kind == DetOpWrite {
			cur, ok := sh.get(op.Key)
			if !ok || cur != tx.ExpectedVal {
				return DetOutcomeAbortPrecondition, nil
			}
		}
	}

	// Commit phase: apply all mutations atomically in deterministic order.
	for i := range ops {
		op := ops[i]
		sh := &c.shards[op.Shard]
		switch op.Kind {
		case DetOpWrite:
			if err := sh.put(op.Key, op.Val); err != nil {
				return 0, err
			}
		case DetOpAdd:
			cur, _ := sh.get(op.Key)
			if err := sh.put(op.Key, cur+op.Val); err != nil {
				return 0, err
			}
		case DetOpSub:
			cur, _ := sh.get(op.Key)
			if err := sh.put(op.Key, cur-op.Val); err != nil {
				return 0, err
			}
		case DetOpDelete:
			sh.del(op.Key)
		}
	}
	return DetOutcomeCommit, nil
}
