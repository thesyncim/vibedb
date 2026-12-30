package driver

import (
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/txnclock"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

// txConflictHistoryKeys caps retained per-table conflict history independently
// of table size or transaction lifetime. Reaching it is deliberately rare:
// the oldest active transaction is conservatively marked conflicting, history
// restarts at the overflowing write, and transactions begun afterwards retain
// exact per-key semantics.
const txConflictHistoryKeys = txnclock.HistoryKeys

const (
	txSerializableReadKeys  = txnclock.HistoryKeys
	txSerializableReadBytes = 1 << 20
)

// txConflictClock is the SQL driver's always-armed view of txnclock.Clock.
//
// Every method is called with database.mu held. The driver arms once on the
// first recorded write and never disarms: under db.mu the unarmed fast path is
// unused, matching the pre-extraction always-on semantics. writes and active
// writes and active are omitted; activeCount mirrors len(c.clock.Active) for
// white-box tests without retaining duplicate history map headers.
type txConflictClock struct {
	// Retain only the empty registration map for a single revision.
	// Concurrent revisions can grow it arbitrarily, so drop it once wide.
	singleRevision map[uint64]uint32
	clock          txnclock.Clock
	pendingAtomic  atomic.Uint64
	activeCount    int
	hasActive      atomic.Bool
	wide           bool
	driverArmed    bool
}

func (c *txConflictClock) flushPendingAtomic() {
	if c.pendingAtomic.Load() == 0 {
		return
	}
	if delta := c.pendingAtomic.Swap(0); delta != 0 {
		c.armDriver()
		c.clock.AdvanceNoActive(delta)
		c.syncView()
	}
}

// recordWriteNoActiveAtomic records one committed write while the caller holds
// db.mu.RLock() instead of db.mu.Lock() whenever no transaction is active on
// this table. Returns false if an active transaction requires the caller to
// record the key under db.mu.Lock() or pendingConflicts.
func (c *txConflictClock) recordWriteNoActiveAtomic() bool {
	if c.hasActive.Load() {
		return false
	}
	c.pendingAtomic.Add(1)
	return true
}

func (c *txConflictClock) syncView() {
	c.activeCount = len(c.clock.Active)
	c.hasActive.Store(c.activeCount != 0)
}

func (c *txConflictClock) armDriver() {
	if c.driverArmed {
		return
	}
	c.clock.Arm()
	c.driverArmed = true
}

func (c *txConflictClock) begin() uint64 {
	c.flushPendingAtomic()
	if c.clock.Active == nil && c.singleRevision != nil {
		c.clock.Active, c.singleRevision = c.singleRevision, nil
	}
	revision := c.clock.Begin()
	if len(c.clock.Active) > 1 {
		c.wide = true
	}
	c.syncView()
	return revision
}

func (c *txConflictClock) conflict(
	begin uint64,
	keys []string,
) (key string, historyOverflow, conflict bool) {
	c.flushPendingAtomic()
	return c.clock.Conflict(begin, keys)
}

func (c *txConflictClock) changedSince(begin uint64) bool {
	c.flushPendingAtomic()
	return c.clock.ChangedSince(begin)
}

func (c *txConflictClock) observe() uint64 {
	c.flushPendingAtomic()
	return c.clock.Observe()
}

func (c *txConflictClock) finish(begin uint64) {
	c.flushPendingAtomic()
	active := c.clock.Active
	c.clock.Finish(begin)
	if c.clock.Active == nil {
		if !c.wide {
			c.singleRevision = active
		}
		c.wide = false
	}
	c.syncView()
}

func (c *txConflictClock) recordKeys(keys []string) {
	if len(keys) == 0 {
		return
	}
	c.flushPendingAtomic()
	c.armDriver()
	c.clock.RecordKeys(keys)
	c.syncView()
}

func (c *txConflictClock) recordKeyBytes(key []byte) {
	c.flushPendingAtomic()
	c.armDriver()
	var one [1]string
	one[0] = byteview.String(key)
	c.clock.RecordKeys(one[:])
	c.syncView()
}

func (c *txConflictClock) recordBinary(keys txnclock.BinaryKeys) {
	if keys == nil || keys.Len() == 0 {
		return
	}
	c.flushPendingAtomic()
	c.armDriver()
	c.clock.RecordBinary(keys)
	c.syncView()
}

func (c *txConflictClock) recordWriteIfNoActive() bool {
	c.flushPendingAtomic()
	c.armDriver()
	if !c.clock.RecordWriteIfNoActive() {
		return false
	}
	c.syncView()
	return true
}

// spilledWriteKeys presents a spilled write set's keys to the clock.
type spilledWriteKeys struct{ set *txSpillSet }

func (s spilledWriteKeys) Len() int { return int(s.set.Count()) }
func (s spilledWriteKeys) Key(index int) []byte {
	return byteview.Bytes(s.set.KeyOf(s.set.Entry(uint64(index))))
}

type seedBinaryKeys []seedDocument

func (s seedBinaryKeys) Len() int             { return len(s) }
func (s seedBinaryKeys) Key(index int) []byte { return byteview.Bytes(s[index].key) }

func (c *txConflictClock) recordSeeds(seeds []seedDocument) {
	if len(seeds) == 0 {
		return
	}
	if c.recordWriteIfNoActive() {
		return
	}
	if len(seeds) <= 16 {
		var stack [16]string
		for i := range seeds {
			stack[i] = seeds[i].key
		}
		c.recordKeys(stack[:len(seeds)])
		return
	}
	c.recordBinary(seedBinaryKeys(seeds))
}

func (c *txConflictClock) finishIfSoleObserver(state *txTable) {
	if state.conflicts == c && len(c.clock.Active) == 1 && c.clock.Active[state.conflictRevision] == 1 {
		c.finish(state.conflictRevision)
		state.conflicts = nil
	}
}

func (c *txConflictClock) recordTransaction(state *txTable) {
	// Publication is terminal under db.mu. If this writer is the sole
	// observer, no other transaction can consult its key history.
	c.finishIfSoleObserver(state)
	if state.writes.count() == 0 {
		return
	}
	if len(c.clock.Active) == 0 {
		for wi := range state.writes.count() {
			_, mutation := state.writes.at(wi)
			if mutation.Existed || !mutation.Remove {
				c.recordWriteIfNoActive()
				return
			}
		}
		return
	}
	if state.writes.Spill() != nil {
		// Recording every key, including ones the transaction inserted and
		// then deleted, is conservative and holds no per-key memory.
		c.recordBinary(spilledWriteKeys{state.writes.Spill()})
		return
	}
	n := state.writes.count()
	if n > 16 {
		allLive := true
		for wi := range n {
			_, mutation := state.writes.at(wi)
			if !mutation.Existed && mutation.Remove {
				allLive = false
				break
			}
		}
		if allLive {
			c.recordBinary(&state.writes)
			return
		}
	}
	var stack [16]string
	keys := stack[:0]
	for wi := range n {
		key, mutation := state.writes.at(wi)
		if mutation.Existed || !mutation.Remove {
			keys = append(keys, key)
		}
	}
	c.recordKeys(keys)
}

func (d *database) observeTableConflict(name string) uint64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	if tbl := d.tables.get(name); tbl != nil {
		return tbl.conflicts.observe()
	}
	return 0
}

// collectionMutationPublished recognizes both an ordinarily visible
// publication and a durability failure whose in-process outcome is uncertain.
// The latter must advance the logical clock conservatively: allowing a
// transaction that began before that write to commit would reopen the ABA hole.
func collectionMutationPublished(
	collection *durable.Table,
	before uint64,
	err error,
) bool {
	if collection == nil {
		return false
	}
	if collection.LatestGeneration() != before {
		return true
	}
	return err != nil && collection.PersistenceError() != nil
}
