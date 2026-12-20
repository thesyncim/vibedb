package replicatedstate

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"io"
	"sync"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store/durable"
)

// One sorted, fixed-width witness per successful direct lane or released abort. There are no
// cached user values or per-key indexes. Each record verifies independently,
// so a retry needs only a binary search even after the voter is retired.
const splitReceiptBytes = 16 + 8 + sha256.Size

func splitReceiptBinding(b Binding) [32]byte {
	// The current catalog already checks monotonic routing and ownership
	// advances. Match all immutable bindings, schema and protection fences.
	b.OwnedRange = Binding{}.OwnedRange
	b.RouteGeneration, b.RoutingVersion, b.OwnershipEpoch = 0, 0, 0
	return SplitCaptureBindingDigest(b)
}

func splitReceiptSeal(record *[splitReceiptBytes]byte, binding, manifest, digest [32]byte) [32]byte {
	h := sha256.New()
	h.Write([]byte("vibedb/split-direct/1"))
	h.Write(binding[:])
	h.Write(manifest[:])
	h.Write(digest[:])
	h.Write(record[:24])
	var out [32]byte
	h.Sum(out[:0])
	return out
}

// SplitReceiptCut pins the system table only for a receipt export.
type SplitReceiptCut struct {
	cut            durable.DatabaseSnapshot
	state          State
	manifestDigest [32]byte
}

func (m *Machine) SplitReceiptCut() (*SplitReceiptCut, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.checkUsable(); err != nil {
		return nil, err
	}
	if !m.initialized || m.state.Applied != m.publication.Applied {
		return nil, ErrInconsistentSnapshot
	}
	cut, err := durable.SnapshotTables([]durable.NamedTable{{Name: systemTableName, Table: m.system.Table}})
	if err != nil {
		return nil, err
	}
	return &SplitReceiptCut{cut: cut, state: cloneState(m.state), manifestDigest: m.manifestDigest}, nil
}

func (s *SplitReceiptCut) Close() error { return s.cut.Close() }
func (s *SplitReceiptCut) State() State { return cloneState(s.state) }

// WriteSplitReceipts streams only the target-control prefix from a certified
// source cut. The caller publishes the completed file atomically.
func (s *SplitReceiptCut) WriteSplitReceipts(w io.Writer) error {
	snap, ok := s.cut.Table(systemTableName)
	if !ok || snap == nil || s.manifestDigest == ([32]byte{}) {
		return ErrInconsistentSnapshot
	}
	lower := [2]byte{transactionControlPrefix, byte(distributedtxn.ReplicatedRoleTarget)}
	upper := lower
	upper[1]++
	binding := splitReceiptBinding(s.state.Binding)
	var buf [MaxTransactionControlRecordBytes]byte
	var scopes [distributedtxn.MaxIntentScopes]distributedtxn.IntentScope
	var record [splitReceiptBytes]byte
	_, err := snap.RangeBoundsRawBuffer(lower[:], upper[:], buf[:0], false, func(k, v []byte) error {
		c, err := OpenTransactionControlInto(v, scopes[:])
		if err != nil {
			return err
		}
		want, err := c.StorageKey()
		if err != nil || !bytes.Equal(k, want[:]) {
			return ErrTransactionStateCorrupt
		}
		q := SplitReceiptChallenge{Lane: c.ID, Binding: binding, Manifest: s.manifestDigest, Command: c.LastCommandDigest}
		scalar := uint64(c.AffectedRows)
		if c.LastOperation != distributedtxn.ReplicatedApplySingleTarget {
			q, scalar, err = s.abortReceipt(snap, c)
			if err != nil || q.Lane == (distributedtxn.ID{}) {
				return err
			}
		} else if c.State != uint8(distributedtxn.TargetReleased) ||
			c.LastResultCode != ResultApplied || !c.AffectedRowsValid || c.AffectedRows < 0 ||
			c.LastAppliedIndex == 0 || c.LastAppliedIndex > s.state.Applied ||
			c.Revision == 0 || c.Revision != c.LastExpectedRevision {
			return nil
		}
		copy(record[:16], c.ID[:])
		binary.LittleEndian.PutUint64(record[16:24], scalar)
		seal := splitReceiptSeal(&record, q.Binding, q.Manifest, q.Command)
		copy(record[24:], seal[:])
		n, err := w.Write(record[:])
		if err == nil && n != len(record) {
			return io.ErrShortWrite
		}
		return err
	})
	return err
}

type receiptScratch struct {
	scopes [distributedtxn.MaxIntentScopes]distributedtxn.IntentScope
	record [splitReceiptBytes]byte
}

var receiptScratchPool = sync.Pool{New: func() any { return new(receiptScratch) }}

// SplitReceiptChallenge binds one issuer lane to one exact logical operation.
// It contains no SQL text, keys, values or credentials.
type SplitReceiptChallenge struct {
	Lane                       distributedtxn.ID
	Binding, Manifest, Command [32]byte
}
type SplitReceiptProof = [splitReceiptBytes]byte

func NewSplitReceiptChallenge(cmd replication.CommandView, manifest [32]byte) (SplitReceiptChallenge, bool) {
	if cmd.Kind() != replication.CommandTransaction || manifest == ([32]byte{}) {
		return SplitReceiptChallenge{}, false
	}
	ws := receiptScratchPool.Get().(*receiptScratch)
	defer receiptScratchPool.Put(ws)
	nested, err := cmd.OpenTransactionInto(ws.scopes[:])
	if err != nil {
		return SplitReceiptChallenge{}, false
	}
	c := nested.Command()
	if c.Operation != distributedtxn.ReplicatedApplySingleTarget || c.Role != distributedtxn.ReplicatedRoleTarget ||
		c.ExpectedRevision == 0 ||
		replication.ID128(c.Target.CoordinatorGroup) != cmd.GroupID ||
		replication.ID128(c.Target.CoordinatorShardIncarnation) != cmd.ShardIncarnation ||
		c.Target.CoordinatorAllocation != cmd.AllocationGeneration {
		return SplitReceiptChallenge{}, false
	}
	binding := splitReceiptBinding(Binding{
		ClusterID:              cmd.ClusterID,
		ClusterIncarnation:     cmd.ClusterIncarnation,
		TopologyRecoveryEpoch:  cmd.TopologyRecoveryEpoch,
		Distribution:           string(cmd.Distribution),
		Shard:                  string(cmd.Shard),
		AllocationGeneration:   cmd.AllocationGeneration,
		ShardIncarnation:       cmd.ShardIncarnation,
		GroupID:                cmd.GroupID,
		ActivePolicyGeneration: cmd.ActivePolicyGeneration,
		ProtectionEpoch:        cmd.ProtectionEpoch,
		SchemaGeneration:       cmd.SchemaGeneration,
	})

	return SplitReceiptChallenge{Lane: c.ID, Binding: binding, Manifest: manifest, Command: LogicalCommandDigest(cmd)}, true
}

func (q SplitReceiptChallenge) Verify(record *SplitReceiptProof) (int64, bool) {
	if record == nil || q.Lane == (distributedtxn.ID{}) || q.Binding == ([32]byte{}) || q.Manifest == ([32]byte{}) || q.Command == ([32]byte{}) || !bytes.Equal(q.Lane[:], record[:16]) {
		return 0, false
	}
	seal := splitReceiptSeal(record, q.Binding, q.Manifest, q.Command)
	rows := int64(binary.LittleEndian.Uint64(record[16:24]))
	if rows < 0 || !bytes.Equal(seal[:], record[24:]) {
		return 0, false
	}
	return rows, true
}

// Lookup reads into caller-owned scratch. Only a verified record may be
// returned to the caller. Never return bytes from a failed search.
func (q SplitReceiptChallenge) Lookup(r io.ReaderAt, size int64, record *SplitReceiptProof) (int64, bool) {
	if size <= 0 || size%splitReceiptBytes != 0 || record == nil || r == nil {
		return 0, false
	}
	for lo, hi := int64(0), size/splitReceiptBytes; lo < hi; {
		mid := lo + (hi-lo)/2
		if n, err := r.ReadAt(record[:], mid*splitReceiptBytes); err != nil || n != len(record) {
			return 0, false
		}
		switch bytes.Compare(record[:16], q.Lane[:]) {
		case -1:
			lo = mid + 1
		case 1:
			hi = mid
		default:
			return q.Verify(record)
		}
	}
	return 0, false
}

// SplitCommitReceipt returns only exact positive evidence. An absent, torn
// or stale archive never authorizes re-execution.
func SplitCommitReceipt(r io.ReaderAt, size int64, cmd replication.CommandView, manifest [32]byte) (int64, bool) {
	q, ok := NewSplitReceiptChallenge(cmd, manifest)
	if !ok {
		return 0, false
	}
	ws := receiptScratchPool.Get().(*receiptScratch)
	defer receiptScratchPool.Put(ws)
	return q.Lookup(r, size, &ws.record)
}
