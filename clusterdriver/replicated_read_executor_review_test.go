package clusterdriver

import (
	"context"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

func TestReplicatedReadReuseLayoutTokensOutliveEpochs(t *testing.T) {
	// TODO(test-seam): newCatalogLayoutEpoch and catalogLayoutIdentity are unexported in sql/driver.
	t.Skip("TODO(test-seam): newCatalogLayoutEpoch and catalogLayoutIdentity are unexported in sql/driver")
}

func TestReplicatedReadReusePreparationOwnsSourceAndAccountsObjects(t *testing.T) {
	// TODO(test-seam): conn, sqldriver.Session{conn, state}, prepared.statement.{text,parser,query,resetReadForReuse,readReuseRetainedBytes,paramPositions}, and reader.conn.{retainReadPreparation,exec} are unexported in sql/driver.
	t.Skip("TODO(test-seam): read-reuse preparation accounting requires unexported sql/driver internals")
}

// Trigger publication precisely after cache lookup, at the constructor's first
// context checkpoint. No production synchronization hooks are necessary.
type readReuseReviewContext struct {
	context.Context
	once func()
}

func (c *readReuseReviewContext) Done() <-chan struct{} {
	if hook := c.once; hook != nil {
		c.once = nil
		hook()
	}
	return nil
}

func TestReplicatedReadReusePublicationBetweenLookupAndAttach(t *testing.T) {
	for _, warm := range []bool{false, true} {
		t.Run(map[bool]string{false: "cold", true: "hit"}[warm], func(t *testing.T) {
			f := newReplicatedReadReuseFixture(t)
			params := []sqldriver.ParamType{sqldriver.ParamTypeText, sqldriver.ParamTypeText}
			if warm {
				lease := acquireReplicatedReadReuseData(t, f, &f.cut, replicatedReadReuseScoreSQL, params, replicatedReadReuseOptions())
				if err := lease.Finish(nil); err != nil {
					t.Fatal(err)
				}
			}
			ctx := &readReuseReviewContext{Context: context.Background(), once: func() {
				core := f.claim.database
				core.Lock()
				core.AdvanceLayoutEpochLocked()
				core.Unlock()
			}}
			lease, err := f.claim.AcquireReplicatedDataRead(ctx, &f.cut, replicatedReadReuseScoreSQL, params, false, replicatedReadReuseOptions())
			if warm {
				if lease != nil || !errors.Is(err, sqldriver.ErrReplicatedReadReuseUnsupported) {
					if lease != nil {
						_ = lease.Abort(nil)
					}
					t.Fatalf("stale hit returned lease=%v error=%v", lease, err)
				}
			} else {
				if err != nil || lease == nil {
					t.Fatalf("cold race: %v", err)
				}
				if lease.slot.cacheable {
					_ = lease.Abort(nil)
					t.Fatal("cold preparation was relabeled with a newer epoch")
				}
				if err := queryReplicatedReadReuseScore(t, lease, []any{"row-00000000", "row-00000064"}, f.rows); err != nil {
					_ = lease.Abort(err)
					t.Fatal(err)
				}
				if err := lease.Finish(nil); err != nil {
					t.Fatal(err)
				}
			}
			if stats := f.claim.replicatedReadReuseStats(); stats.RetainedSlots != 0 || stats.RetainedBytes != 0 {
				t.Fatalf("raced preparation was retained: %+v", stats)
			}
		})
	}
}

func TestReplicatedReadReuseAcquirePanicRetiresReservation(t *testing.T) {
	for _, warm := range []bool{false, true} {
		t.Run(map[bool]string{false: "cold", true: "hit"}[warm], func(t *testing.T) {
			f := newReplicatedReadReuseFixture(t)
			params := []sqldriver.ParamType{sqldriver.ParamTypeText, sqldriver.ParamTypeText}
			if warm {
				lease := acquireReplicatedReadReuseData(t, f, &f.cut, replicatedReadReuseScoreSQL, params, replicatedReadReuseOptions())
				if err := lease.Finish(nil); err != nil {
					t.Fatal(err)
				}
			}
			const cause = "injected constructor panic"
			ctx := &readReuseReviewContext{Context: context.Background(), once: func() { panic(cause) }}
			func() {
				defer func() {
					if got := recover(); got != cause {
						t.Fatalf("panic=%v, want %q", got, cause)
					}
				}()
				_, _ = f.claim.AcquireReplicatedDataRead(ctx, &f.cut, replicatedReadReuseScoreSQL, params, false, query.ExecOptions{})
			}()
			cache := f.claim.readReuse
			cache.mu.Lock()
			defer cache.mu.Unlock()
			for i := range cache.slots {
				if slot := &cache.slots[i]; slot.active || slot.reader != nil {
					t.Fatalf("panic retained slot %d", i)
				}
			}
			if cache.retained != 0 {
				t.Fatalf("panic retained %d bytes", cache.retained)
			}
		})
	}
}

func TestReplicatedReadReuseResetDeclinePreservesSuccessfulRead(t *testing.T) {
	// TODO(test-seam): conn, sqldriver.Session{conn, state}, and prepared.statement.replicatedReadReuseEligible() are unexported in sql/driver.
	t.Skip("TODO(test-seam): read-reuse reset decline test requires unexported sql/driver internals")
}

func TestReplicatedReadReuseAbortClosesUnpublishedRows(t *testing.T) {
	// TODO(test-seam): conn, sqldriver.Session{conn, state}, reader.session.current, and reader.conn.{open,closed,db,tx} are unexported in sql/driver.
	t.Skip("TODO(test-seam): unpublished rows abort test requires unexported sql/driver internals")
}

func TestReplicatedReadReuseQueryPanicStopsContextWatcher(t *testing.T) {
	// TODO(test-seam): session.conn and session.conn.exec.Options.Cancel are unexported in sql/driver.
	t.Skip("TODO(test-seam): context watcher panic test requires unexported sql/driver internals")
}
