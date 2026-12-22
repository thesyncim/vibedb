package gatewayruntime

import (
	"context"
	"encoding/hex"
	"errors"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/raftservice"
	vibejson "github.com/thesyncim/vibejson"
)

// schemaRecoveryAttempt bounds one attempt to finish the open schema changes.
const schemaRecoveryAttempt = 2 * time.Minute

// schemaRecovery finishes the schema changes that an earlier run left open.
// It tries once when the node starts to serve, and again only when something
// happened that can unblock them: a group of this node has a new leader, a
// peer started, or a statement met an unfinished change. There is no timer.
type schemaRecovery struct {
	ctx     context.Context
	attempt func(context.Context) error
	leaders *raftservice.LeaderWatch
	logf    func(string, ...any)

	mu             sync.Mutex
	running, again bool
	event          chan struct{} // closed at the next event, if anyone waits
	work           sync.WaitGroup
}

// start reports an event and asks for an attempt. During one it asks for
// another, should that one fail: the event may have come too late for it.
func (r *schemaRecovery) start() {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.announce()
	r.demand()
}

// request asks for an attempt without an event.
func (r *schemaRecovery) request() {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.running {
		r.demand()
	}
}

// nextEvent returns a channel that is closed at the next event.
func (r *schemaRecovery) nextEvent() <-chan struct{} {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.event == nil {
		r.event = make(chan struct{})
	}
	return r.event
}

func (r *schemaRecovery) announce() {
	if r.event != nil {
		close(r.event)
		r.event = nil
	}
}

func (r *schemaRecovery) demand() {
	if r.ctx.Err() != nil {
		return
	}
	if r.running {
		r.again = true
		return
	}
	r.running = true
	r.work.Add(1)
	go r.run()
}

func (r *schemaRecovery) run() {
	defer r.work.Done()
	for {
		if r.leaders != nil {
			r.leaders.Arm(r.start)
		}
		ctx, cancel := context.WithTimeout(r.ctx, schemaRecoveryAttempt)
		err := r.attempt(ctx)
		cancel()
		if err != nil && r.ctx.Err() == nil && !errors.Is(err, errSchemaChangeOpen) && r.logf != nil {
			r.logf("gateway: finish open schema changes: %v", err)
		}
		r.mu.Lock()
		if err == nil {
			if r.leaders != nil {
				r.leaders.Disarm()
			}
			r.announce()
		}
		if err == nil || !r.again || r.ctx.Err() != nil {
			r.running, r.again = false, false
			r.mu.Unlock()
			return
		}
		r.again = false
		r.mu.Unlock()
	}
}

// wait returns when no attempt runs. The context has ended before.
func (r *schemaRecovery) wait() {
	if r != nil {
		// start checks the context under mu, so none begins after this.
		r.mu.Lock()
		r.mu.Unlock() //nolint:staticcheck // a barrier
		r.work.Wait()
	}
}

// errSchemaChangeOpen keeps a participant's recovery waiting for events: the
// DDL owner finishes the change.
var errSchemaChangeOpen = errors.New("gateway: a schema change is unfinished")

// askOwnerToSettle tells the DDL owner that this node is up, if a schema
// change is open.
func (runtime *Runtime) askOwnerToSettle(ctx context.Context, dial gateway.DialFunc) error {
	open, err := openSchemaOperation(ctx, runtime.authority)
	if err != nil || !open {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, runtime.config.TLSHandshakeTimeout+schemaSettleReply)
	defer cancel()
	deadline, _ := ctx.Deadline()
	actor := runtime.config.InternalAuthority
	raw, err := vibejson.Marshal(&gatewayDDLForwardRequest{Op: "schema_settle", Actor: hex.EncodeToString(actor.Node[:]),
		Generation: actor.Generation, Deadline: deadline.UnixNano()})
	if err != nil {
		return err
	}
	if err = exchangeGatewayDDLForward(ctx, dial, runtime.config.DDLOwnerAddress, deadline, raw); err != nil {
		return err
	}
	return errSchemaChangeOpen
}

// schemaSettleReply bounds the owner's answer, which only starts an attempt.
const schemaSettleReply = 5 * time.Second

func openSchemaOperation(ctx context.Context, authority *gateway.ReplicatedCatalogAuthority) (bool, error) {
	operations, err := authority.ReadOperationIDs(ctx)
	if err != nil {
		return false, err
	}
	for _, id := range operations {
		record, err := authority.ReadOperation(ctx, id)
		if err != nil {
			return false, err
		}
		if record.Kind == gateway.ReplicatedOperationSchema &&
			(record.State == gateway.ReplicatedOperationPlanned || record.State == gateway.ReplicatedOperationRunning) {
			return true, nil
		}
	}
	return false, nil
}
