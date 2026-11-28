//go:build amd64 || arm64 || loong64 || mips64 || mips64le || ppc64 || ppc64le || riscv64 || s390x || wasm

package shardservice

import "github.com/thesyncim/vibedb/internal/hlc"

// On 64-bit targets, 8-byte alignment leaves 7B after Kind, 4B after RowBatch,
// and 7B after ErrorKind, so the 12-byte HLC timestamp packs inline with zero
// size growth, zero offset shift, and zero allocations.
type (
	observedSlotA uint32
	observedSlotB uint32
	observedSlotC int32
)

// ObservedTimestamp returns the serving shard's HLC timestamp carried on r,
// or the zero Timestamp when absent.
func (r *ShardResponse) ObservedTimestamp() hlc.Timestamp {
	if r == nil {
		return hlc.Timestamp{}
	}
	wall := int64(uint64(r.observedA)<<32 | uint64(r.observedB))
	return hlc.Timestamp{WallTime: wall, Logical: int32(r.observedC)}
}

// SetObservedTimestamp records the serving shard's HLC timestamp on r so the
// gateway can advance its clock causally without enlarging ShardResponse.
func (r *ShardResponse) SetObservedTimestamp(ts hlc.Timestamp) {
	if r == nil {
		return
	}
	u := uint64(ts.WallTime)
	r.observedA = observedSlotA(u >> 32)
	r.observedB = observedSlotB(u)
	r.observedC = observedSlotC(ts.Logical)
}
