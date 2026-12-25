package driver

import (
	"context"
	"slices"
	"sync"

	"github.com/thesyncim/vibedb/store/durable"
)

// databaseLock is the database's lock. Statements that change one table may
// give it up before their rows are durable and wait for the sync without it, so
// clients that write at the same time share syncs. Readers do not see such held
// rows, and every other holder of the exclusive lock finds them settled.
type databaseLock struct {
	sync.RWMutex
	// held are the tables that may have held rows. listing guards it from other
	// holders of the shared lock.
	held    []*durable.Table
	listing sync.Mutex
}

func (l *databaseLock) Lock() {
	l.RWMutex.Lock()
	l.settle(nil)
}

func (l *databaseLock) TryLock() bool {
	if !l.RWMutex.TryLock() {
		return false
	}
	l.settle(nil)
	return true
}

// settle makes held rows durable in every table but one. A sync that fails
// leaves its table refusing writes, so the caller meets the error there.
func (l *databaseLock) settle(except *durable.Table) {
	kept := l.held[:0]
	for _, table := range l.held {
		if table == except {
			kept = append(kept, table)
		} else {
			_ = table.Settle()
		}
	}
	clear(l.held[len(kept):])
	l.held = kept
}

// list notes that table may have held rows.
func (l *databaseLock) list(table *durable.Table) {
	l.listing.Lock()
	if !slices.Contains(l.held, table) {
		l.held = append(l.held, table)
	}
	l.listing.Unlock()
}

// writerLock is databaseLock for a statement that knows about held rows.
type writerLock databaseLock

func (l *writerLock) Lock()         { l.RWMutex.Lock() }
func (l *writerLock) TryLock() bool { return l.RWMutex.TryLock() }
func (l *writerLock) Unlock()       { l.RWMutex.Unlock() }

// holdWritesLocked lets the statement's changes to t become durable after the
// lock is given up, by unlockWriter. It settles what the statement would not
// expect to find held, and reports whether t's changes are held.
func (d *database) holdWritesLocked(name string, t *table) bool {
	if t.collection == nil || t.isColumnar() || d.catalog.ReplicatedShardStore != nil ||
		d.stageHasDerivedIndexesLocked(name) {
		d.mu.settle(nil)
		return false
	}
	if len(t.meta.ForeignKeys) != 0 || d.hasReferencingForeignKeysLocked(name) {
		// A row must not outlive the parent it was checked against, nor a
		// child be missed.
		d.mu.settle(t.collection)
	}
	d.mu.list(t.collection)
	t.collection.HoldAcks()
	return true
}

// unlockWriter gives up the lock. If held is not nil it then waits until the
// statement's changes to it, and those the statement read, are durable.
func (d *database) unlockWriter(held *table, err error) error {
	if held == nil {
		d.mu.Unlock()
		return err
	}
	ack := held.collection.TakeAck()
	d.mu.Unlock()
	if ackErr := ack.Wait(); err == nil {
		err = ackErr
	}
	return err
}

// claimTable makes the caller, which holds d.mu for reading, the only writer of
// t until releaseTable: every other writer holds d.mu exclusively or claims t.
// What it checks therefore still holds when it writes. It must queue the
// conflicts of its write before it gives up d.mu.
func (d *database) claimTable(t *table) {
	t.claim.Lock()
	d.mu.list(t.collection)
	t.collection.HoldAcks()
}

// releaseTable ends claimTable. The caller waits for the acknowledgement
// after it has given up d.mu.
func (t *table) releaseTable() durable.WriteAck {
	ack := t.collection.TakeAck()
	t.claim.Unlock()
	return ack
}

func lockWriterContext(ctx context.Context, l *databaseLock) error {
	return lockContext(ctx, (*writerLock)(l))
}
