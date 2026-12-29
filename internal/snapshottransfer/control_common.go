package snapshottransfer

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/rafttransport"
)

type controlCoreConfig[Req, Rec comparable] struct {
	invalidErr, missingErr, conflictErr, outcomeErr error
	operationOf                                     func(Req) [32]byte
	recordOp                                        func(Rec) [32]byte
	recordReq                                       func(Rec) Req
	validReq                                        func(Req) bool
	validRec                                        func(Rec) bool
	newRunning                                      func(Req) Rec
	readRec                                         func(context.Context, [32]byte) (Rec, error)
	publishRec                                      func(context.Context, uint64, Rec) error
}

type controlCore[Req, Rec comparable] struct {
	cfg                         controlCoreConfig[Req, Rec]
	readDeadline, writeDeadline rafttransport.DeadlineFunc
	slots                       chan struct{}
	stripes                     []sync.Mutex
}

func newControlCore[Req, Rec comparable](
	maxConcurrent int, readDeadline, writeDeadline rafttransport.DeadlineFunc, cfg controlCoreConfig[Req, Rec],
) controlCore[Req, Rec] {
	return controlCore[Req, Rec]{
		cfg: cfg, readDeadline: readDeadline, writeDeadline: writeDeadline,
		slots: make(chan struct{}, maxConcurrent), stripes: make([]sync.Mutex, maxConcurrent),
	}
}

func (c *controlCore[Req, Rec]) acquire(operation [32]byte) (*sync.Mutex, error) {
	select {
	case c.slots <- struct{}{}:
	default:
		return nil, ErrBound
	}
	stripe := &c.stripes[binary.LittleEndian.Uint64(operation[:8])%uint64(len(c.stripes))]
	stripe.Lock()
	return stripe, nil
}

func (c *controlCore[Req, Rec]) release(stripe *sync.Mutex) {
	stripe.Unlock()
	<-c.slots
}

func (c *controlCore[Req, Rec]) observe(ctx context.Context, operation [32]byte) (Rec, error) {
	var zero Rec
	if ctx == nil || operation == ([32]byte{}) {
		return zero, c.cfg.invalidErr
	}
	record, err := c.cfg.readRec(ctx, operation)
	if err != nil {
		return zero, err
	}
	if !c.cfg.validRec(record) || c.cfg.recordOp(record) != operation {
		return zero, c.cfg.conflictErr
	}
	return record, nil
}

func (c *controlCore[Req, Rec]) loadOrCreate(ctx context.Context, req Req) (Rec, error) {
	var zero Rec
	record, err := c.cfg.readRec(ctx, c.cfg.operationOf(req))
	if errors.Is(err, c.cfg.missingErr) {
		record = c.cfg.newRunning(req)
		if err = c.publishExact(ctx, 0, record); err != nil {
			return zero, err
		}
		return record, nil
	}
	if err != nil {
		return zero, err
	}
	if !c.cfg.validRec(record) || c.cfg.recordReq(record) != req {
		return zero, c.cfg.conflictErr
	}
	return record, nil
}

func (c *controlCore[Req, Rec]) publishExact(ctx context.Context, expected uint64, desired Rec) error {
	err := c.cfg.publishRec(ctx, expected, desired)
	if err == nil {
		return nil
	}
	settled, readErr := c.cfg.readRec(ctx, c.cfg.recordOp(desired))
	if readErr == nil && settled == desired {
		return nil
	}
	return errors.Join(c.cfg.outcomeErr, err, readErr)
}

func (c *controlCore[Req, Rec]) beginExecute(ctx context.Context, req Req) (*sync.Mutex, error) {
	if ctx == nil || !c.cfg.validReq(req) {
		return nil, c.cfg.invalidErr
	}
	if cause := context.Cause(ctx); cause != nil {
		return nil, cause
	}
	return c.acquire(c.cfg.operationOf(req))
}

func (c *controlCore[Req, Rec]) execute(
	ctx context.Context, req Req,
	isSettled func(Rec) bool,
	advance func(Rec) (Rec, uint64, error),
	postHook func(Rec) error,
) (Rec, error) {
	var zero Rec
	stripe, err := c.beginExecute(ctx, req)
	if err != nil {
		return zero, err
	}
	defer c.release(stripe)
	record, err := c.loadOrCreate(ctx, req)
	if err != nil {
		return record, err
	}
	if isSettled(record) {
		if postHook != nil {
			if err = postHook(record); err != nil {
				return zero, err
			}
		}
		return record, nil
	}
	terminal, expected, err := advance(record)
	if err != nil {
		return zero, err
	}
	if err = c.publishExact(ctx, expected, terminal); err != nil {
		return zero, err
	}
	if postHook != nil {
		if err = postHook(terminal); err != nil {
			return zero, err
		}
	}
	return terminal, nil
}

func (c *controlCore[Req, Rec]) writeResponse(conn rafttransport.PeerConnection, write func(io.Writer) error) error {
	if err := setStreamDeadline(conn.SetWriteDeadline, c.writeDeadline, c.cfg.invalidErr); err != nil {
		return err
	}
	return write(conn)
}

func appendControlRequestPrefix(b []byte, magic [8]byte, op, step [32]byte) {
	copy(b[:8], magic[:])
	copy(b[8:40], op[:])
	copy(b[40:72], step[:])
}

func openControlRequestPrefix(raw []byte, magic [8]byte, invalidErr error) (op, step [32]byte, err error) {
	if !bytes.Equal(raw[:8], magic[:]) {
		return op, step, invalidErr
	}
	copy(op[:], raw[8:40])
	copy(step[:], raw[40:72])
	return op, step, nil
}

func executeControlExchange[Rec any](
	ctx context.Context, opener BootstrapControlStreamOpener,
	readDeadlineFn, writeDeadlineFn rafttransport.DeadlineFunc,
	target rafttransport.NodeID, group raftmember.GroupKey, encoded []byte,
	readResp func(io.Reader) (Rec, error), invalidErr, authErr, unknownErr error,
) (Rec, error) {
	var zero Rec
	if cause := context.Cause(ctx); cause != nil {
		return zero, cause
	}
	conn, err := opener.OpenShardControl(ctx, target)
	if err != nil {
		closeIfNonNil(conn)
		return zero, err
	}
	if conn == nil {
		return zero, invalidErr
	}
	defer conn.Close()
	peer := conn.PeerIdentity()
	wantDomain := rafttransport.TrustDomain{ClusterID: group.ClusterID, ClusterIncarnation: group.ClusterIncarnation}
	if conn.TrafficClass() != rafttransport.TrafficShardControl || peer.Node != target || peer.TrustDomain != wantDomain {
		return zero, authErr
	}
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	if err = setStreamDeadline(conn.SetWriteDeadline, func() time.Time { return boundedDeadline(ctx, writeDeadlineFn()) }, invalidErr); err != nil {
		return zero, err
	}
	if err = writeFull(conn, encoded); err != nil {
		return zero, errors.Join(unknownErr, err)
	}
	if err = setStreamDeadline(conn.SetReadDeadline, func() time.Time { return boundedDeadline(ctx, readDeadlineFn()) }, unknownErr); err != nil {
		return zero, errors.Join(unknownErr, err)
	}
	record, err := readResp(conn)
	if err != nil {
		return zero, errors.Join(unknownErr, err)
	}
	return record, nil
}

func boundedDeadline(ctx context.Context, configured time.Time) time.Time {
	if configured.IsZero() {
		return time.Time{}
	}
	if deadline, found := ctx.Deadline(); found && deadline.Before(configured) {
		return deadline
	}
	return configured
}
