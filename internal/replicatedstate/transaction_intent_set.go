package replicatedstate

import (
	"bytes"
	"hash/maphash"
	"slices"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/replication"
)

// A transaction already owns each distinct intent key in its planned rows.
// Store only row offsets (plus one for the empty sentinel). At most one
// insertion per mutation keeps this table at or below half full.
type intentIndex struct {
	seed  maphash.Seed
	slots []uint32
	used  int
}

func newIntentIndex(mutations int) intentIndex {
	return intentIndex{seed: maphash.MakeSeed(), slots: make([]uint32, 2*min(mutations, 256))}
}

// findOrReserve reserves the next row on a miss. Append that row before
// the next lookup. Probe order never determines durable row order.
func (idx *intentIndex) findOrReserve(rows []transactionRowMutation, key []byte) *transactionRowMutation {
	if idx.used*2 == len(idx.slots) {
		old := idx.slots
		idx.slots = make([]uint32, max(2, len(old)*2))
		for _, n := range old {
			if n != 0 {
				idx.insert(rows, rows[n-1].key, n)
			}
		}
	}
	prior := idx.insert(rows, key, uint32(len(rows)+1))
	if prior == nil {
		idx.used++
	}
	return prior
}

func (idx *intentIndex) insert(rows []transactionRowMutation, key []byte, offset uint32) *transactionRowMutation {
	slot := int(maphash.Bytes(idx.seed, key) % uint64(len(idx.slots)))
	for {
		n := idx.slots[slot]
		if n == 0 {
			idx.slots[slot] = offset
			return nil
		}
		if bytes.Equal(rows[n-1].key, key) {
			return &rows[n-1]
		}
		slot++
		if slot == len(idx.slots) {
			slot = 0
		}
	}
}

// One target plan owns this workspace under Machine.mu through admission
// or synchronous persistence. Batch overlays have a different lifetime and
// pass nil. Only the initial reservation survives a command. Additional
// chunks and larger indexes are owned exclusively by the current plan.
type intentWorkspace struct{ *intentBuffers }
type intentBuffers struct {
	rows   []transactionRowMutation
	slots  []uint32
	data   []byte
	active bool
}

func (w *intentWorkspace) release() {
	if w.intentBuffers == nil || !w.active {
		return
	}
	// A refused vote can truncate plan.rows or fail partway through staging.
	// Clear the entire reservation, including any abandoned prefix.
	clear(w.rows)
	w.active = false
}

type intentPlanner struct {
	workspace *intentWorkspace
	index     intentIndex
	tail      []byte
	left      int
	chunkCap  int
}

// Page and whole-command transitions own the same row format. Bound the
// initial row reservation even when thousands of mutations share one key.
func (p *transactionCommandPlan) intentRows(count, relations int) intentPlanner {
	n := min(count, 256)
	rowCount := n + relations + 1
	w := p.intentScratch
	if w == nil || w.intentBuffers != nil && w.active || len(p.rows) != 0 {
		p.rows = slices.Grow(p.rows, rowCount)
		return intentPlanner{index: newIntentIndex(count), left: count}
	}
	if w.intentBuffers == nil {
		w.intentBuffers = new(intentBuffers)
	}
	w.active = true
	w.rows = slices.Grow(w.rows[:0], rowCount)[:rowCount]
	p.rows = w.rows[:0:rowCount]
	w.slots = slices.Grow(w.slots[:0], 2*n)[:2*n]
	clear(w.slots)
	return intentPlanner{index: intentIndex{seed: maphash.MakeSeed(), slots: w.slots}, left: count, workspace: w}
}

// intentKeyBuf holds one intent storage key without allocating.
type intentKeyBuf struct {
	b [maxTransactionIntentKeyBytes]byte
	n int
}

func (k *intentKeyBuf) slice() []byte { return k.b[:k.n:k.n] }

func (p *intentPlanner) reserve(rows []transactionRowMutation, relation replication.RelationID, raw []byte) (intentKeyBuf, bool, error) {
	var key intentKeyBuf
	encoded, err := AppendTransactionIntentStorageKey(key.b[:0], relation, raw)
	if err != nil {
		return key, false, err
	}
	key.n = len(encoded)
	if prior := p.index.findOrReserve(rows, key.slice()); prior != nil {
		if !prior.delete {
			if _, err := OpenTransactionIntentForKey(prior.value, relation, raw); err != nil {
				return key, false, ErrTransactionStateCorrupt
			}
		}
		return key, false, nil
	}
	return key, true, nil
}

// Grow by independent chunks. Earlier rows never move. Size only from
// distinct keys as they arrive, without scanning large command values.
func (p *intentPlanner) take(n int) []byte {
	if len(p.tail) < n {
		const maxChunk = 64 << 10
		rowEst := min(n, 256)
		base := min(p.left, 256) * rowEst
		if p.chunkCap == 0 {
			p.chunkCap = base
		} else if p.chunkCap < maxChunk {
			p.chunkCap = min(p.chunkCap*2, maxChunk)
		}
		need := max(n, min(p.chunkCap, p.left*rowEst))
		if need > maxChunk && n <= maxChunk {
			need = maxChunk
		}
		if w := p.workspace; w != nil && need <= maxChunk {
			// A release may reuse a larger preparation buffer, but another
			// chunk must never overwrite rows already emitted by this plan.
			if cap(w.data) < need {
				w.data = make([]byte, need)
			}
			p.tail = w.data
			p.workspace = nil
		} else {
			p.tail = make([]byte, need)
		}
	}
	row := p.tail[:n:n]
	p.tail = p.tail[n:]
	p.left--
	return row
}

func (p *intentPlanner) put(plan *transactionCommandPlan, key []byte, id distributedtxn.ID, relation replication.RelationID, raw []byte) error {
	n, _ := TransactionIntentResidentBytes(len(raw))
	row := p.take(int(n))
	copy(row, key)
	value, err := AppendTransactionIntent(row[len(key):len(key)], id, relation, raw)
	if err != nil {
		return err
	}
	plan.rows = append(plan.rows, transactionRowMutation{key: row[:len(key):len(key)], value: value})
	return nil
}

func (p *intentPlanner) remove(plan *transactionCommandPlan, relation replication.RelationID, raw []byte) (uint64, error) {
	key, fresh, err := p.reserve(plan.rows, relation, raw)
	if err != nil || !fresh {
		return 0, err
	}
	row := p.take(key.n)
	copy(row, key.slice())
	plan.rows = append(plan.rows, transactionRowMutation{key: row, delete: true})
	plan.delta.intentRows--
	return TransactionIntentResidentBytes(len(raw))
}
