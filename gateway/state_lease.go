package gateway

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/suspendclock"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson"
)

// stateLeaseTerm is how long a gateway may decide by the roles and views it
// holds after it asked the catalog group for the newest generation. A
// statement that takes something away returns one term after it commits
// (endOldLeases), so no gateway starts a statement under the old state
// once it has returned. Every gateway must use the same term.
const stateLeaseTerm = time.Second

// stateLeaseSettle is the wait after a commit. It is longer than the term
// so that clocks running at slightly different rates cannot overlap.
const stateLeaseSettle = stateLeaseTerm + stateLeaseTerm/20

// stateLeaseRenewTimeout bounds one renewal, including its retries while
// the catalog group elects a leader.
const stateLeaseRenewTimeout = 3 * time.Second

var errStateLease = sqlStateError{"57P03",
	"the catalog cannot be reached to confirm current roles and views; try again"}

// stateLease is a gateway's permission to decide by the catalog state it
// holds. Statements renew it: there is no background work, and an idle
// gateway holds no lease.
type stateLease struct {
	// start is when the newest confirmed read was sent, not answered: the
	// catalog cannot have changed before it. It is a suspendclock reading
	// plus one, and zero without a lease.
	start atomic.Int64
	mu    sync.Mutex
	next  *stateLeaseRenewal
}

type stateLeaseRenewal struct {
	done chan struct{}
	err  error
}

// age is the time since the lease started. Without a clock there is none.
func (l *stateLease) age() (time.Duration, bool) {
	start := l.start.Load()
	if start == 0 {
		return 0, false
	}
	now, err := suspendclock.Now()
	return now - time.Duration(start-1), err == nil
}

// holdCatalog returns once this gateway may decide by the catalog snapshot it
// holds. Inside a term that costs one clock read; past half of it the
// statement also starts a renewal and does not wait for it.
func (b *PostgreSQLBackend) holdCatalog(ctx context.Context) error {
	l := &b.lease
	age, held := l.age()
	if held && age < stateLeaseTerm/2 {
		return nil
	}
	l.mu.Lock()
	renewal := l.next
	if renewal == nil {
		renewal = &stateLeaseRenewal{done: make(chan struct{})}
		l.next = renewal
		// Many statements can wait for one renewal, so no single
		// statement's cancellation ends it.
		go b.renewStateLease(renewal)
	}
	l.mu.Unlock()
	if held && age < stateLeaseTerm {
		return nil
	}
	select {
	case <-renewal.done:
		return renewal.err
	case <-ctx.Done():
		return context.Cause(ctx)
	}
}

func (b *PostgreSQLBackend) renewStateLease(renewal *stateLeaseRenewal) {
	ctx, cancel := context.WithTimeout(context.Background(), stateLeaseRenewTimeout)
	defer cancel()
	start, err := b.confirmCatalog(ctx)
	for delay := 10 * time.Millisecond; err != nil; delay = min(2*delay, 200*time.Millisecond) {
		select {
		case <-time.After(delay):
			start, err = b.confirmCatalog(ctx)
			continue
		case <-ctx.Done():
		}
		break
	}
	l := &b.lease
	l.mu.Lock()
	defer l.mu.Unlock()
	if err != nil {
		renewal.err = errStateLease
	} else {
		l.start.Store(int64(start) + 1)
	}
	l.next = nil
	close(renewal.done)
}

// confirmCatalog makes this gateway hold at least the generation that is
// current at the returned time.
func (b *PostgreSQLBackend) confirmCatalog(ctx context.Context) (time.Duration, error) {
	start, err := suspendclock.Now()
	if err != nil {
		return 0, err
	}
	generation, err := b.extensionCatalog.headGeneration(ctx)
	if err != nil {
		return start, err
	}
	for {
		current := b.Executor.catalog.Current()
		if current.Generation() >= generation {
			return start, nil
		}
		if err := b.Executor.refreshAfterCatalogMiss(ctx, current.Generation()); err != nil {
			return start, err
		}
	}
}

// headGeneration reads the current catalog generation with one linearizable
// read of the small record published with every head.
func (authority *ReplicatedCatalogAuthority) headGeneration(ctx context.Context) (uint64, error) {
	result, err := authority.readRaw(ctx, replicatedCatalogHeadWitnessKey, uint32(maxReplicatedCatalogBytes))
	if err != nil {
		return 0, err
	}
	if !result.Found {
		return 0, ErrReplicatedCatalogMissing
	}
	payload, err := openTypedControlPlaneDocument(result.Value,
		replicatedCatalogHeadWitnessDocumentID[:], maxReplicatedCatalogHeadWitnessBytes)
	if err != nil {
		return 0, err
	}
	var witness persistedCatalogHeadWitness
	if err := vibejson.Unmarshal(payload, &witness); err != nil || witness.Generation == 0 {
		return 0, ErrReplicatedCatalog
	}
	return witness.Generation, nil
}

// endOldLeases makes the reply of the current statement wait until every
// lease that may predate a change this gateway knows is committed has ended.
//
// The wait belongs to the reply, not to the statement: nothing is held during
// it, statements sent together wait once, and the outcome is already decided,
// so neither a cancellation nor a timeout can turn a committed change into an
// error or have it reported before it is in force.
func (s *postgresSession) endOldLeases() {
	if !s.backend.catalogObjectsFollowed() {
		return
	}
	s.replyAfter = time.Now().Add(stateLeaseSettle)
	if !s.repliesDeferred {
		s.AwaitReply()
	}
}

// DeferReplies implements pgwire.BackendReplyWaiter.
func (s *postgresSession) DeferReplies() { s.repliesDeferred = true }

// AwaitReply implements pgwire.BackendReplyWaiter. Sleeping longer than the
// leases last, as after a suspend, is safe.
func (s *postgresSession) AwaitReply() {
	if s.replyAfter.IsZero() {
		return
	}
	time.Sleep(time.Until(s.replyAfter))
	s.replyAfter = time.Time{}
}

// expandViews expands the views of text, a query being executed that parses to
// tree, by the definitions that are current now. A query that names none does not need the
// catalog group.
func (b *PostgreSQLBackend) expandViews(ctx context.Context, text string, tree *sqlast.SelectStmt) (string, bool, error) {
	views := b.viewRegistry()
	for {
		generation := views.currentGeneration()
		out, expanded, err := views.expandViews(tree)
		if err != nil || !expanded {
			return out, expanded, err
		}
		if err := b.holdViews(ctx); err != nil {
			return "", false, err
		}
		if views.currentGeneration() == generation {
			return out, true, nil
		}
		// The expansion used the tree up.
		if tree, err = sqlast.Parse(text); err != nil {
			return "", false, err
		}
	}
}

// holdViews makes the view definitions held here current.
func (b *PostgreSQLBackend) holdViews(ctx context.Context) error {
	if !b.catalogObjectsFollowed() {
		return nil
	}
	if err := b.holdCatalog(ctx); err != nil {
		return err
	}
	if !b.syncCatalogObjects() {
		return errStateLease
	}
	return nil
}
