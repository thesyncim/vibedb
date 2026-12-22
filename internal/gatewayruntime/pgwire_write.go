package gatewayruntime

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime/trace"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/shardservice"
	"github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
)

const (
	maxPostgreSQLWriteJournalBytes = 4 << 20
	maxPostgreSQLWriteParameters   = 1 << 16

	// Version 1 is the deployed journal format. The ParamTypes member is omitted
	// from its Query JSON, preserving its exact bytes. Version 2 is selected only
	// while a typed query is retained, so an older binary rejects the record at
	// its version fence instead of decoding and replaying it without the type
	// metadata.
	postgresWriteJournalVersionUntyped = 1
	postgresWriteJournalVersionTyped   = 2
)

type postgresDurableService interface {
	durableRequestService
	ReplayBatch(context.Context, serviceauthz.Authority, durableExecBatchIdentity, []gateway.Query) (durableExecBatchExecuteResult, bool, error)
}

// Production writers persist two issuer domains in one serialized outbox.
// One outbox preserves table ordering across execution protocols.
type postgresModeDurableService interface {
	ExecBatchMode(context.Context, serviceauthz.Authority, durableExecBatchIdentity, []gateway.Query, gateway.DurableSQLExecutionMode) (durableExecBatchExecuteResult, error)
	ReplayBatchMode(context.Context, serviceauthz.Authority, durableExecBatchIdentity, []gateway.Query, gateway.DurableSQLExecutionMode) (durableExecBatchExecuteResult, bool, error)
}

type postgresPreparedDirectService interface {
	PrepareDirectBatch(context.Context, serviceauthz.Authority, durableExecBatchIdentity, []gateway.Query) (*gateway.DurableSQLDirectPlan, error)
	ExecutePreparedDirectBatch(context.Context, serviceauthz.Authority, durableExecBatchIdentity, []gateway.Query, *gateway.DurableSQLDirectPlan, bool) (durableExecBatchExecuteResult, error)
}

type postgresCoordinatedIssuer struct {
	Installation replication.ID128
	Sequence     uint64
	Reference    gateway.ReplicatedIssuerReference
}

// Alias without the public wire decoder: the private checksummed journal stores
// the complete typed ACK, not the public protocol's flattened JSON envelope.
type postgresStoredAck durableExecBatchAckWireRequest
type postgresWriteRecord struct {
	DirectPlan   *gateway.DurableSQLDirectPlan   `json:",omitempty"`
	Mode         gateway.DurableSQLExecutionMode `json:",omitempty"`
	Coordinated  *postgresCoordinatedIssuer      `json:",omitempty"`
	Version      uint32
	Table        string `json:",omitempty"`
	Authority    serviceauthz.Authority
	Installation replication.ID128
	Sequence     uint64
	Reference    gateway.ReplicatedIssuerReference
	Identity     durableExecBatchIdentity
	Query        *gateway.Query
	Ack          *postgresStoredAck
}

// One bounded, serialized lane is sufficient for the opt-in local development
// endpoint. No state or worker is allocated when PostgreSQL is disabled. The
// journal is a native client outbox: PG reconnects do NOT carry an idempotency
// key and must never be advertised as exactly-once application retries.
type postgresDurableWriter struct {
	path       string
	lock       *os.File
	gate       chan struct{}
	service    postgresDurableService
	record     postgresWriteRecord
	poison     error
	needsDrain atomic.Bool
	// recipeMayBeAdmitted reports that some execution of the retained
	// recipe's identity may have attempted ledger admission: one returned
	// without ErrDurableSQLNotAdmitted, or the recipe was reopened from the
	// journal with its history unknown. While it is false every execution of
	// the identity proved that it admitted nothing, so the recipe has nothing
	// to recover.
	recipeMayBeAdmitted bool
	// recoveryWindow bounds the pre-admission retries of one statement.
	recoveryWindow time.Duration
}

func (w *postgresDurableWriter) syncNeedsDrain() {
	w.needsDrain.Store(w.poison != nil || w.record.Query != nil || w.record.Ack != nil)
}

// The storage sentinel is also used to classify unresolved distributed work.
// Its "reopen required" text is not a PostgreSQL client recovery instruction:
// a healthy outbox can resolve the original identity without either handle
// being reopened. Keep the complete typed cause, but report the actual owner
// and recovery state at the SQL boundary.
type postgresWriteOutcomeError struct {
	request  replication.ID128
	previous bool
	poisoned bool
	cause    error
}

func (e *postgresWriteOutcomeError) Error() string {
	state := "server retains the request for automatic recovery"
	if e.poisoned {
		state = "server-side storage recovery is required"
	}
	if e.previous {
		return fmt.Sprintf("previous PostgreSQL write %x is awaiting recovery; this statement was not executed; %s; reconnecting does not resolve or cancel the previous write", e.request, state)
	}
	return fmt.Sprintf("PostgreSQL write outcome unknown for request %x; %s; do not resubmit the write without verifying its outcome; reconnecting does not resolve or cancel it", e.request, state)
}

func (e *postgresWriteOutcomeError) Unwrap() error { return e.cause }

func (w *postgresDurableWriter) outcomeError(id replication.ID128, err error, previous bool) error {
	return &postgresWriteOutcomeError{request: id,
		previous: previous, poisoned: w.poison != nil,
		cause: errors.Join(durable.ErrCommitOutcomeUnknown, err)}
}

func openPostgresDurableWriter(path string, authority serviceauthz.Authority, service postgresDurableService, table ...string) (*postgresDurableWriter, error) {
	if len(table) > 1 || len(table) == 1 && table[0] == "" {
		return nil, errInvalidDurableRequestAdapter
	}
	if path == "" || !authority.Valid() || service == nil {
		return nil, errInvalidDurableRequestAdapter
	}
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return nil, err
	}
	for _, name := range []string{path, path + ".lock"} {
		info, err := os.Lstat(name)
		if err == nil && !info.Mode().IsRegular() {
			return nil, fmt.Errorf("gateway: PostgreSQL journal must be a regular file")
		}
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
	}
	lock, err := os.OpenFile(path+".lock", os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err = storeio.LockWriter(lock); err != nil {
		_ = lock.Close()
		return nil, err
	}
	w := &postgresDurableWriter{path: path, lock: lock, gate: make(chan struct{}, 1), service: service,
		recoveryWindow: preAdmissionWriteRecoveryWindow}
	w.gate <- struct{}{}
	fail := func(err error) (*postgresDurableWriter, error) { _ = w.Close(); return nil, err }
	file, err := os.Open(path)
	if err == nil {
		raw, readErr := io.ReadAll(io.LimitReader(file, maxPostgreSQLWriteJournalBytes+1))
		err = errors.Join(readErr, file.Close())
		if err != nil {
			return fail(err)
		}
		if len(raw) <= sha256.Size || len(raw) > maxPostgreSQLWriteJournalBytes {
			return fail(errInvalidDurableRequestAdapter)
		}
		digest := sha256.Sum256(raw[sha256.Size:])
		if !bytes.Equal(digest[:], raw[:sha256.Size]) {
			return fail(errInvalidDurableRequestAdapter)
		}
		if err = vibejson.Unmarshal(raw[sha256.Size:], &w.record); err != nil {
			return fail(err)
		}
		if !validPostgresWriteJournalVersion(&w.record) || w.record.Authority != authority || w.record.Installation == (replication.ID128{}) || w.record.Sequence == 0 {
			return fail(errInvalidDurableRequestAdapter)
		}
		if _, modeAware := service.(postgresModeDurableService); w.record.Mode != gateway.DurableSQLLegacyAuto && !modeAware {
			return fail(errInvalidDurableRequestAdapter)
		}
		if _, prepared := service.(postgresPreparedDirectService); w.record.DirectPlan != nil && !prepared {
			return fail(errInvalidDurableRequestAdapter)
		}
		if len(table) == 1 && w.record.Table != table[0] {
			return fail(errInvalidDurableRequestAdapter)
		}
		if ref := w.record.Reference; ref.GrantDigest != (replication.Digest{}) && (ref.Installation != w.record.Installation || ref.Epoch != 1 || ref.LaneOrdinal != 0) {
			return fail(errInvalidDurableRequestAdapter)
		}
		if w.record.Query != nil {
			if !validDurableExecBatchIdentity(w.record.Identity) || !w.pendingIssuerMatches() {
				return fail(errInvalidDurableRequestAdapter)
			}
		} else if w.record.Ack != nil {
			return fail(errInvalidDurableRequestAdapter)
		}
		if w.record.Ack != nil && (!validDurableExecBatchAckRequest((*durableExecBatchAckWireRequest)(w.record.Ack)) ||
			w.record.Ack.Identity.RequestID != w.record.Identity.RequestID ||
			w.record.Ack.Identity.Reference != w.record.Identity.Reference ||
			w.record.Ack.Identity.IssuerSequence != w.record.Identity.IssuerSequence ||
			w.record.Mode == gateway.DurableSQLDirectOnly) {
			return fail(errInvalidDurableRequestAdapter)
		}
		w.recipeMayBeAdmitted = w.record.Query != nil
		w.syncNeedsDrain()
		return w, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return fail(err)
	}
	w.record = postgresWriteRecord{Version: postgresWriteJournalVersionUntyped, Authority: authority, Sequence: 1}
	if len(table) == 1 {
		w.record.Table = table[0]
	}
	if _, err = rand.Read(w.record.Installation[:]); err != nil {
		return fail(err)
	}
	if err = w.save(); err != nil {
		return fail(err)
	}
	w.syncNeedsDrain()
	return w, nil
}

func (w *postgresDurableWriter) save() (err error) {
	region := trace.StartRegion(context.Background(), "pg.outbox.save")
	defer region.End()
	defer func() {
		if err != nil {
			w.poison = err
		}
		w.syncNeedsDrain()
	}()
	if w.poison != nil {
		return w.poison
	}
	version, versionErr := postgresWriteRecordVersion(&w.record)
	if versionErr != nil {
		return versionErr
	}
	w.record.Version = version
	raw, err := vibejson.Marshal(&w.record)
	if err != nil {
		return err
	}
	if len(raw)+sha256.Size > maxPostgreSQLWriteJournalBytes {
		return gateway.ErrTransactionByteLimit
	}
	digest := sha256.Sum256(raw)
	// The single-writer lock owns one fixed staging slot, including after a
	// crash. Staging is never admission authority; only the synced rename is.
	name := w.path + ".pending"
	if info, statErr := os.Lstat(name); statErr == nil {
		if !info.Mode().IsRegular() {
			return errInvalidDurableRequestAdapter
		}
		if err = os.Remove(name); err != nil {
			return err
		}
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return statErr
	}
	file, err := os.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		w.poison = err
		return err
	}
	defer os.Remove(name)
	if _, err = file.Write(digest[:]); err == nil {
		_, err = file.Write(raw)
	}
	if err == nil {
		err = file.Sync()
	}
	err = errors.Join(err, file.Close())
	if err == nil {
		err = os.Rename(name, w.path)
	}
	if err == nil {
		var dir *os.File
		dir, err = os.Open(filepath.Dir(w.path))
		if err == nil {
			err = errors.Join(dir.Sync(), dir.Close())
		}
	}
	if err != nil {
		w.poison = err
	}
	return err
}

func (w *postgresDurableWriter) Close() error {
	<-w.gate
	defer func() {
		w.syncNeedsDrain()
		w.gate <- struct{}{}
	}()
	if w.lock == nil {
		return nil
	}
	err := errors.Join(storeio.UnlockWriter(w.lock), w.lock.Close())
	w.lock = nil
	w.poison = errInvalidDurableRequestAdapter
	w.syncNeedsDrain()
	return err
}

func (w *postgresDurableWriter) finishAck(ctx context.Context) error {
	if w.record.Ack == nil {
		return nil
	}
	if _, err := w.service.AckExecBatch(ctx, w.record.Authority, durableExecBatchAckWireRequest(*w.record.Ack)); err != nil {
		return err
	}
	sequence := &w.record.Sequence
	if w.record.Mode == gateway.DurableSQLCoordinated {
		if w.record.Coordinated == nil {
			return errInvalidDurableRequestAdapter
		}
		sequence = &w.record.Coordinated.Sequence
	}
	if *sequence == ^uint64(0) {
		return errInvalidDurableRequestAdapter
	}
	(*sequence)++
	w.record.Identity = durableExecBatchIdentity{}
	w.record.Query, w.record.Ack, w.record.DirectPlan = nil, nil, nil
	w.record.Version = postgresWriteJournalVersionUntyped
	return w.save()
}

func (w *postgresDurableWriter) resolve(ctx context.Context, fresh bool) (*gateway.Result, error) {
	ctx, authorityErr := serviceauthz.WithAuthority(ctx, w.record.Authority)
	if authorityErr != nil {
		return nil, authorityErr
	}
	if w.poison != nil {
		return nil, w.poison
	}
	if w.record.Ack != nil {
		return nil, w.finishAck(ctx)
	}
	if w.record.Query == nil {
		return nil, nil
	}
	queries := []gateway.Query{*w.record.Query}
	var result durableExecBatchExecuteResult
	var err error
	found := false
	if w.record.DirectPlan != nil {
		service, ok := w.service.(postgresPreparedDirectService)
		if !ok {
			return nil, errInvalidDurableRequestAdapter
		}
		region := trace.StartRegion(ctx, "pg.direct.execute")
		result, err = service.ExecutePreparedDirectBatch(
			ctx, w.record.Authority, w.record.Identity, queries, w.record.DirectPlan, !fresh,
		)
		region.End()
		w.observeExecution(err)
		found = true
	} else if !fresh {
		if service, ok := w.service.(postgresModeDurableService); ok {
			result, found, err = service.ReplayBatchMode(ctx, w.record.Authority, w.record.Identity, queries, w.record.Mode)
		} else {
			result, found, err = w.service.ReplayBatch(ctx, w.record.Authority, w.record.Identity, queries)
		}
		if errors.Is(err, gateway.ErrDurableSQLExpired) {
			return nil, errors.Join(w.retireExpiredRecipe(), err)
		}
		if err != nil && !errors.Is(err, gateway.ErrDurableSQLAborted) {
			return nil, err
		}
	}
	if !found {
		if service, ok := w.service.(postgresModeDurableService); ok {
			result, err = service.ExecBatchMode(ctx, w.record.Authority, w.record.Identity, queries, w.record.Mode)
		} else {
			result, err = w.service.ExecBatch(ctx, w.record.Authority, w.record.Identity, queries)
		}
		w.observeExecution(err)
	}
	if errors.Is(err, gateway.ErrDurableSQLExpired) {
		return nil, errors.Join(w.retireExpiredRecipe(), err)
	}
	if err != nil && !errors.Is(err, gateway.ErrDurableSQLAborted) {
		if fresh && (errors.Is(err, gateway.ErrDurableSQLNotAdmitted) && !preAdmissionWriteRetry(err) ||
			errors.Is(err, gateway.ErrDurableSQLAdmissionBackpressure)) {
			// A definite refusal checked by one authority before any proposal
			// (mode, version, authorization). Reuse the sequence but never the
			// failed command's nonce for the next independent write. A ledger
			// capacity refusal is also final: the ledger proved no head exists
			// for this identity and wrote nothing.
			if saveErr := w.dropRefusedRecipe(); saveErr != nil {
				// The old durable outbox may still authorize recovery. A refusal
				// is final only after its removal is durable too.
				return nil, errors.Join(durable.ErrCommitOutcomeUnknown, err, saveErr)
			}
		}
		// A transient serving-fence or proposal refusal keeps the exact recipe
		// and identity: ErrDurableSQLNotAdmitted speaks only for the
		// invocation that returned it, and an earlier one of this identity may
		// have been admitted. Write retries this identity, which the request
		// ledger settles exactly once; a new identity could apply it twice.
		// Write's exit (statementError) drops the recipe only when every
		// execution of the identity proved it admitted nothing.
		return nil, err
	}
	// A coordinated statement whose planning matched no row proposes nothing
	// and has no ledger entry to acknowledge. The executor reports it as a
	// direct zero-row completion (it checks the ledger for a retained outcome
	// of this identity first), so it completes like any direct result.
	noWrite := w.record.Mode == gateway.DurableSQLCoordinated && result.Direct &&
		result.Result != nil && result.Result.RowsAffected == 0 &&
		result.Ack == (durableExecBatchAckWireRequest{})
	if w.record.Mode == gateway.DurableSQLCoordinated && result.Direct && !noWrite ||
		w.record.Mode == gateway.DurableSQLDirectOnly && !result.Direct ||
		result.Result == nil || !result.Direct && !validDurableExecBatchAckRequest(&result.Ack) ||
		result.Direct && result.Ack != (durableExecBatchAckWireRequest{}) {
		return nil, errInvalidDurableRequestAdapter
	}
	if result.Direct {
		if w.record.Sequence == ^uint64(0) {
			return nil, errInvalidDurableRequestAdapter
		}
		w.record.Sequence++
		w.record.Identity = durableExecBatchIdentity{}
		w.record.Query = nil
		w.record.DirectPlan = nil
		w.record.Version = postgresWriteJournalVersionUntyped
		if saveErr := w.save(); saveErr != nil {
			return nil, saveErr
		}
		return result.Result, err
	}
	ack := postgresStoredAck(result.Ack)
	w.record.Ack = &ack
	if saveErr := w.save(); saveErr != nil {
		return nil, saveErr
	}
	// Terminal outcome is already known and durably retained. ACK cleanup must
	// not turn a committed success into an apparent failed write.
	_ = w.finishAck(ctx)
	return result.Result, err
}

func (w *postgresDurableWriter) resolveLeaderChanges(ctx context.Context, fresh bool) (*gateway.Result, error) {
	result, err := w.resolve(ctx, fresh)
	// Both unresolved execution and terminal ACK cleanup retain the exact
	// durable identity. A new statement cannot overtake either one.
	for retry := 0; retry < 3 && w.poison == nil && w.record.Query != nil && ctx.Err() == nil &&
		!errors.Is(err, gateway.ErrDurableSQLNotAdmitted) && !errors.Is(err, gateway.ErrDurableSQLAborted) &&
		!errors.Is(err, gateway.ErrDurableSQLExpired) &&
		(errors.Is(err, gateway.ErrReplicatedLeader) || errors.Is(err, gateway.ErrReplicatedReadBehind)); retry++ {
		timer := time.NewTimer(time.Duration(retry+1) * 100 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
		case <-timer.C:
			result, err = w.resolve(ctx, false)
		}
	}
	return result, err
}

func (w *postgresDurableWriter) Write(ctx context.Context, authority serviceauthz.Authority, q gateway.Query) (*gateway.Result, error) {
	region := trace.StartRegion(ctx, "pg.write")
	defer region.End()
	if authority != w.record.Authority {
		return nil, gateway.ErrReplicatedUnauthorized
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-w.gate:
	}
	defer func() {
		w.syncNeedsDrain()
		w.gate <- struct{}{}
	}()
	result, err := w.write(ctx, authority, q)
	if err != nil {
		return nil, w.statementError(err)
	}
	return result, nil
}

// statementError is the one exit of a failed statement, and it keeps the
// PostgreSQL class truthful about the outbox. A retained recipe is a write
// that may still apply: the writer re-drives it before the next statement,
// so the client must not resubmit it and the error is an unknown outcome
// (SQLSTATE 40003). A recipe whose every execution proved that it admitted
// nothing (ErrDurableSQLNotAdmitted on each) has nothing to recover; it is
// dropped durably first, and the error then keeps its own class, so a 40001
// leaves no retained recipe that could apply the statement a second time.
func (w *postgresDurableWriter) statementError(err error) error {
	var outcome *postgresWriteOutcomeError
	if errors.As(err, &outcome) || w.record.Query == nil {
		return err
	}
	id := w.record.Identity.RequestID
	if w.poison == nil && !w.recipeMayBeAdmitted && w.record.Ack == nil &&
		errors.Is(err, gateway.ErrDurableSQLNotAdmitted) &&
		!errors.Is(err, durable.ErrCommitOutcomeUnknown) {
		if dropErr := w.dropRefusedRecipe(); dropErr != nil {
			return w.outcomeError(id, errors.Join(err, dropErr), false)
		}
		return err
	}
	return w.outcomeError(id, err, false)
}

// observeExecution records what one execution of the retained identity
// proved about admission.
func (w *postgresDurableWriter) observeExecution(err error) {
	if err == nil || !errors.Is(err, gateway.ErrDurableSQLNotAdmitted) {
		w.recipeMayBeAdmitted = true
	}
}

func (w *postgresDurableWriter) write(ctx context.Context, authority serviceauthz.Authority, q gateway.Query) (*gateway.Result, error) {
	if w.poison != nil {
		return nil, w.poison
	}
	previousID := w.record.Identity.RequestID
	if _, err := w.resolveLeaderChanges(ctx, false); err != nil && !postgresWriteSettled(err) || w.record.Query != nil {
		return nil, w.outcomeError(previousID, err, true)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	mode := gateway.DurableSQLLegacyAuto
	if _, ok := w.service.(postgresModeDurableService); ok {
		mode = gateway.DurableSQLDirectOnly
	}
	result, err := w.admitted(ctx, authority, q, &mode)
	// A request a group refused because its reclaim floor passed the
	// request's begin aborted having written nothing anywhere, and its
	// outcome is acknowledged (no recipe is retained). Re-plan it under a
	// new identity, whose fresh begin clears that floor, as the single-group
	// path does; the client sees one statement.
	// A group draining for a schema or topology step refuses every begin the
	// same way, so the retries pace themselves until the drain ends or the
	// statement does; the client then gets the last refusal, a retryable
	// conflict that wrote nothing.
	for attempt := 0; postgresWriteReclaimed(err) && w.poison == nil && w.record.Query == nil; attempt++ {
		if attempt > 0 {
			timer := time.NewTimer(preAdmissionWriteRetryDelay(attempt - 1))
			select {
			case <-ctx.Done():
				timer.Stop()
			case <-timer.C:
			}
		}
		if ctx.Err() != nil {
			break
		}
		result, err = w.admitted(ctx, authority, q, &mode)
	}
	return result, err
}

// postgresWriteReclaimed reports a durable abort whose only refusal was a
// group's reclaim floor passing the request's begin.
func postgresWriteReclaimed(err error) bool {
	code, ok := gateway.DurableSQLAbortResultCode(err)
	return ok && code == replicatedstate.ResultTransactionReclaimed
}

// admitted runs the statement once under a new identity, retrying refusals
// that prove nothing was admitted.
func (w *postgresDurableWriter) admitted(ctx context.Context, authority serviceauthz.Authority, q gateway.Query, mode *gateway.DurableSQLExecutionMode) (*gateway.Result, error) {
	result, err := w.attempt(ctx, authority, q, mode)
	// A membership or ownership transition refuses the prepared fence before
	// Raft admits the command, so the sequence was not consumed. Replicas fence
	// the old route as soon as the transition applies, which precedes the
	// catalog publication that carries the new route; the refusal persists until
	// that publication reaches this gateway. Replan against the refreshed
	// catalog until it converges, bounded by time rather than attempt count so
	// a slower publication under load is still absorbed.
	//
	// A refused attempt that was executed keeps its recipe, and every retry
	// re-drives that same identity: the ledger returns the retained outcome if
	// it was in fact admitted, or applies it once. Only a statement that never
	// reached execution, or a direct plan whose group changed (which recovery
	// cannot rebind) and whose every execution proved it admitted nothing, is
	// re-planned under a new identity.
	deadline := time.Now().Add(w.recoveryWindow)
	for attempt := 0; preAdmissionWriteRetry(err) && w.poison == nil &&
		ctx.Err() == nil && time.Now().Before(deadline); attempt++ {
		timer := time.NewTimer(preAdmissionWriteRetryDelay(attempt))
		select {
		case <-ctx.Done():
			timer.Stop()
			if w.record.Query == nil {
				return nil, ctx.Err()
			}
			return nil, errors.Join(err, ctx.Err())
		case <-timer.C:
		}
		if w.record.Query != nil && w.retainedIdentityRecoverable(ctx, authority) {
			result, err = w.resolve(ctx, false)
			continue
		}
		if w.record.Query != nil {
			if w.recipeMayBeAdmitted {
				// Neither re-drivable nor provably unadmitted: its outcome is
				// unknown, and statementError reports it so.
				break
			}
			id := w.record.Identity.RequestID
			if dropErr := w.dropRefusedRecipe(); dropErr != nil {
				return nil, w.outcomeError(id, errors.Join(err, dropErr), false)
			}
		}
		result, err = w.attempt(ctx, authority, q, mode)
	}
	return result, err
}

// attempt runs the statement once under a new identity in mode. A direct-only
// statement the planner proves direct-ineligible before admission falls back
// to the coordinated mode, which stays in effect for the statement's retries.
func (w *postgresDurableWriter) attempt(ctx context.Context, authority serviceauthz.Authority, q gateway.Query, mode *gateway.DurableSQLExecutionMode) (*gateway.Result, error) {
	result, err := w.writeFresh(ctx, authority, q, *mode)
	if *mode == gateway.DurableSQLDirectOnly && errors.Is(err, gateway.ErrDurableSQLDirectIneligible) &&
		errors.Is(err, gateway.ErrDurableSQLNotAdmitted) && w.record.Query == nil && w.poison == nil {
		*mode = gateway.DurableSQLCoordinated
		result, err = w.writeFresh(ctx, authority, q, *mode)
	}
	return result, err
}

// retainedIdentityRecoverable reports whether the retained recipe can be
// re-driven under its own identity. Coordinated and legacy statements are
// re-planned from SQL on every attempt, so they always can. A prepared direct
// plan stays on the original group even if a split moved its key to a child.
func (w *postgresDurableWriter) retainedIdentityRecoverable(ctx context.Context, authority serviceauthz.Authority) bool {
	if w.record.DirectPlan == nil {
		return true
	}
	service, ok := w.service.(postgresPreparedDirectService)
	if !ok || w.record.Query == nil {
		return false
	}
	// A fresh plan may now name a split child. A certified child may
	// retain positive proof of the original group’s commit.
	if w.recipeMayBeAdmitted {
		if retained, ok := service.(interface {
			retainsDirectPlan(*gateway.DurableSQLDirectPlan) bool
		}); ok && retained.retainsDirectPlan(w.record.DirectPlan) {
			return true
		}
	}
	current, err := service.PrepareDirectBatch(ctx, authority, w.record.Identity, []gateway.Query{*w.record.Query})
	return err == nil && current != nil &&
		gateway.DirectMutationRecoverableRoute(w.record.DirectPlan.Target.Route, current.Target.Route)
}

// postgresWriteSettled reports a definite statement outcome that leaves no
// retained recipe: a durable abort, or a request recovery settled as not
// executed.
func postgresWriteSettled(err error) bool {
	return errors.Is(err, gateway.ErrDurableSQLAborted) || errors.Is(err, gateway.ErrDurableSQLExpired)
}

// retireExpiredRecipe durably discards a recipe whose request recovery
// settled as not executed and advances the lane past its sequence: the ledger
// admitted that sequence, so the next statement must take the next one. The
// statement's caller gets the definite ErrDurableSQLExpired. A retained
// recipe found expired after a writer restart is retired the same way.
func (w *postgresDurableWriter) retireExpiredRecipe() error {
	sequence := &w.record.Sequence
	if w.record.Mode == gateway.DurableSQLCoordinated {
		if w.record.Coordinated == nil {
			return errInvalidDurableRequestAdapter
		}
		sequence = &w.record.Coordinated.Sequence
	}
	if *sequence == ^uint64(0) {
		return errInvalidDurableRequestAdapter
	}
	(*sequence)++
	w.record.Identity = durableExecBatchIdentity{}
	w.record.Query, w.record.Ack, w.record.DirectPlan = nil, nil, nil
	w.record.Version = postgresWriteJournalVersionUntyped
	return w.save()
}

// dropRefusedRecipe durably discards a refused direct recipe that recovery
// cannot rebind, so the statement is re-planned under a new identity.
func (w *postgresDurableWriter) dropRefusedRecipe() error {
	w.record.Query = nil
	w.record.DirectPlan = nil
	w.record.Identity = durableExecBatchIdentity{}
	w.record.Version = postgresWriteJournalVersionUntyped
	return w.save()
}

const preAdmissionWriteRecoveryWindow = 10 * time.Second

func preAdmissionWriteRetryDelay(attempt int) time.Duration {
	const initial, ceiling = 20 * time.Millisecond, 250 * time.Millisecond
	delay := initial << min(attempt, 4)
	return min(delay, ceiling)
}

func preAdmissionWriteRetry(err error) bool {
	return err != nil && errors.Is(err, gateway.ErrDurableSQLNotAdmitted) &&
		!errors.Is(err, durable.ErrCommitOutcomeUnknown) &&
		(errors.Is(err, raftserve.ErrProposalRefused) || errors.Is(err, raftservice.ErrServingFence))
}

func (w *postgresDurableWriter) writeFresh(ctx context.Context, authority serviceauthz.Authority, q gateway.Query, mode gateway.DurableSQLExecutionMode) (*gateway.Result, error) {
	installation, reference, sequence := &w.record.Installation, &w.record.Reference, &w.record.Sequence
	if mode == gateway.DurableSQLCoordinated {
		if w.record.Coordinated == nil {
			lane := &postgresCoordinatedIssuer{Sequence: 1}
			if _, err := rand.Read(lane.Installation[:]); err != nil {
				return nil, err
			}
			w.record.Coordinated = lane
			// Persist installation before opening its replicated grant, so an
			// uncertain grant response cannot create a new installation on restart.
			if err := w.save(); err != nil {
				return nil, err
			}
		}
		installation, reference, sequence = &w.record.Coordinated.Installation, &w.record.Coordinated.Reference, &w.record.Coordinated.Sequence
	}
	if reference.GrantDigest == (replication.Digest{}) {
		grant, err := w.service.OpenIssuer(ctx, authority, gateway.ReplicatedIssuerOpen{Installation: *installation, Epoch: 1})
		if err != nil {
			// The lane is opened before this statement has an identity or an
			// outbox recipe and before ExecBatch, the only call that creates
			// its ledger request: nothing of the statement was admitted.
			return nil, errors.Join(gateway.ErrDurableSQLNotAdmitted, err)
		}
		*reference = gateway.ReplicatedIssuerReference{Installation: grant.Installation, Epoch: grant.Epoch, LaneOrdinal: grant.LaneOrdinal, GrantDigest: grant.GrantDigest}
	}
	identity := durableExecBatchIdentity{Reference: *reference, IssuerSequence: *sequence}
	if _, err := rand.Read(identity.RequestID[:]); err != nil {
		return nil, err
	}
	// The begin is stamped once here and persisted with the identity, so
	// every retry and restart replays the same request bytes.
	gateway.StampNewRequestID((*requestledger.RequestID)(&identity.RequestID))
	if !validDurableExecBatchIdentity(identity) {
		return nil, errInvalidDurableRequestAdapter
	}
	// Own all caller bytes before publication; PG bind buffers are reused.
	queries, err := vibejson.Marshal(&q)
	if err != nil {
		return nil, err
	}
	if len(queries) > maxPostgreSQLWriteJournalBytes/2 {
		return nil, gateway.ErrTransactionByteLimit
	}
	var owned gateway.Query
	if err = vibejson.Unmarshal(queries, &owned); err != nil {
		return nil, err
	}
	version, err := postgresWriteJournalVersion(&owned)
	if err != nil {
		return nil, err
	}
	var directPlan *gateway.DurableSQLDirectPlan
	if service, ok := w.service.(postgresPreparedDirectService); ok && mode == gateway.DurableSQLDirectOnly {
		// No mutation has been proposed. Keep preparation outside the outbox
		// publication so an interrupted read cannot leave a half-prepared write.
		region := trace.StartRegion(ctx, "pg.direct.prepare")
		directPlan, err = service.PrepareDirectBatch(ctx, authority, identity, []gateway.Query{owned})
		region.End()
		if err != nil {
			return nil, errors.Join(gateway.ErrDurableSQLNotAdmitted, err)
		}
		if directPlan == nil {
			return nil, errInvalidDurableRequestAdapter
		}
	}
	w.record.Version = version
	w.record.Mode = mode
	w.record.DirectPlan = directPlan
	w.record.Query, w.record.Identity = &owned, identity
	w.recipeMayBeAdmitted = false
	if err = w.save(); err != nil {
		return nil, w.outcomeError(identity.RequestID, err, false)
	}
	// A leader transition is not a new application request. Resolve the exact
	// fsynced identity before reporting an unknown outcome to PostgreSQL. This
	// bounded slow path adds no work to successful writes and never mints a new
	// nonce, reorders the table lane, or retries a final refusal/abort.
	result, err := w.resolveLeaderChanges(ctx, true)
	if err != nil && !errors.Is(err, gateway.ErrDurableSQLNotAdmitted) && !postgresWriteSettled(err) &&
		!errors.Is(err, gateway.ErrDurableSQLAdmissionBackpressure) {
		return nil, w.outcomeError(identity.RequestID, err, false)
	}
	return result, err
}

func postgresWriteJournalVersion(query *gateway.Query) (uint32, error) {
	if query == nil || query.ParamTypes == nil {
		return postgresWriteJournalVersionUntyped, nil
	}
	if len(query.ParamTypes) == 0 ||
		len(query.ParamTypes) != len(query.Params) ||
		len(query.ParamTypes) > maxPostgreSQLWriteParameters {
		return 0, errInvalidDurableRequestAdapter
	}
	typed := false
	for index, parameterType := range query.ParamTypes {
		if parameterType >= driver.ParamTypeInvalid {
			return 0, errInvalidDurableRequestAdapter
		}
		if !query.Params[index].Valid() {
			return 0, errInvalidDurableRequestAdapter
		}
		if parameterType != driver.ParamTypeUnspecified &&
			query.Params[index].Kind == shardservice.ParamDocument {
			return 0, errInvalidDurableRequestAdapter
		}
		typed = typed || parameterType != driver.ParamTypeUnspecified
	}
	if !typed {
		return 0, errInvalidDurableRequestAdapter
	}
	return postgresWriteJournalVersionTyped, nil
}

// Versions 3/4 fence two-domain recovery from older binaries. The query
// encoding is unchanged from versions 1/2, respectively. Versions 5/6 also
// retain an exact prepared direct recipe, which must never be replanned.
func postgresWriteRecordVersion(record *postgresWriteRecord) (uint32, error) {
	if record == nil || record.Mode > gateway.DurableSQLCoordinated {
		return 0, errInvalidDurableRequestAdapter
	}
	if lane := record.Coordinated; lane != nil {
		if lane.Installation == (replication.ID128{}) || lane.Installation == record.Installation || lane.Sequence == 0 {
			return 0, errInvalidDurableRequestAdapter
		}
		if ref := lane.Reference; ref.GrantDigest != (replication.Digest{}) &&
			(ref.Installation != lane.Installation || ref.Epoch != 1 || ref.LaneOrdinal != 0) {
			return 0, errInvalidDurableRequestAdapter
		}
	}
	if record.Mode == gateway.DurableSQLCoordinated && record.Coordinated == nil {
		return 0, errInvalidDurableRequestAdapter
	}
	version, err := postgresWriteJournalVersion(record.Query)
	if record.DirectPlan != nil {
		if record.Mode != gateway.DurableSQLDirectOnly || record.Query == nil || record.Ack != nil ||
			record.DirectPlan.Key.Request != requestledger.RequestID(record.Identity.RequestID) ||
			record.DirectPlan.Key.IssuerSequence != record.Identity.IssuerSequence {
			return 0, errInvalidDurableRequestAdapter
		}
		version += 4
	} else if record.Mode != gateway.DurableSQLLegacyAuto || record.Coordinated != nil {
		version += 2
	}
	return version, err
}

func (w *postgresDurableWriter) pendingIssuerMatches() bool {
	installation, reference, sequence := w.record.Installation, w.record.Reference, w.record.Sequence
	if w.record.Mode == gateway.DurableSQLCoordinated {
		if w.record.Coordinated == nil {
			return false
		}
		installation, reference, sequence = w.record.Coordinated.Installation, w.record.Coordinated.Reference, w.record.Coordinated.Sequence
	}
	return w.record.Identity.Reference.Installation == installation &&
		w.record.Identity.Reference == reference && w.record.Identity.IssuerSequence == sequence
}

func validPostgresWriteJournalVersion(record *postgresWriteRecord) bool {
	if record == nil {
		return false
	}
	version, err := postgresWriteRecordVersion(record)
	if err != nil {
		return false
	}
	return record.Version == version
}

func (w *postgresDurableWriter) Run(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		select {
		case <-ctx.Done():
			return
		case <-w.gate:
		default:
			continue
		}
		if w.record.Query != nil {
			attempt, cancel := context.WithTimeout(ctx, 30*time.Second)
			_, _ = w.resolve(attempt, false)
			cancel()
			w.syncNeedsDrain()
		}
		w.gate <- struct{}{}
	}
}
