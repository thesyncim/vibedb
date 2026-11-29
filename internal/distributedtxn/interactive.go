package distributedtxn

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/hlc"
)

const (
	// DefaultMaxGroups is the default maximum number of distinct shard groups
	// a single interactive distributed transaction may touch.
	DefaultMaxGroups = 256

	// DefaultMaxKeys is the default maximum number of tracked read+write keys
	// in a single interactive distributed transaction.
	DefaultMaxKeys = 65536

	// DefaultMaxBytes is the default maximum staged key+value payload size
	// in a single interactive distributed transaction (64 MiB).
	DefaultMaxBytes int64 = 64 << 20

	// DefaultMaxUncertaintyRestarts bounds in-place ReadCut restarts on a single Read.
	DefaultMaxUncertaintyRestarts = 8

	// DefaultIntentConflictRetries bounds intent-resolution retries on a single Read.
	DefaultIntentConflictRetries = 4
)

var (
	// ErrTxnClosed is returned when operating on an already committed or rolled-back transaction.
	ErrTxnClosed = errors.New("distributed transaction is already closed")

	// ErrTxnRestartRequired is returned when a read encounters a version inside
	// the HLC uncertainty window after prior reads/writes have already occurred,
	// requiring the caller to retry the transaction at a newer snapshot timestamp.
	ErrTxnRestartRequired = errors.New("distributed transaction restart required due to read uncertainty")

	// ErrSavepointNotFound is returned when RollbackTo or ReleaseSavepoint
	// references a savepoint name that does not exist in the active transaction.
	ErrSavepointNotFound = errors.New("distributed transaction savepoint not found")

	// ErrInvalidSavepoint is returned when a savepoint name is empty.
	ErrInvalidSavepoint = errors.New("distributed transaction savepoint name must not be empty")

	// ErrTxnLimitExceeded is returned when a transaction exceeds its configured
	// MaxGroups, MaxKeys, or MaxBytes bound.
	ErrTxnLimitExceeded = errors.New("distributed transaction resource limit exceeded")

	// ErrInvalidConfig is returned by NewInteractiveCoordinator when required
	// dependencies are missing or invalid.
	ErrInvalidConfig = errors.New("distributed transaction coordinator configuration is invalid")
)

// RestartRequiredError wraps ErrTxnRestartRequired with the conflicting
// timestamp observed inside the HLC uncertainty window.
type RestartRequiredError struct {
	GroupID    uint64
	ObservedTS hlc.Timestamp
}

func (e *RestartRequiredError) Error() string {
	return ErrTxnRestartRequired.Error()
}

func (e *RestartRequiredError) Unwrap() error {
	return ErrTxnRestartRequired
}

// IsolationLevel controls commit-time conflict validation for interactive transactions.
type IsolationLevel uint8

const (
	// IsolationSerializable validates both write-write conflicts and read-set
	// freshness (preventing write-skew across shards).
	IsolationSerializable IsolationLevel = iota

	// IsolationSnapshot enforces globally consistent MVCC snapshots and
	// first-committer-wins write-write conflict detection without read-set validation.
	IsolationSnapshot
)

// InteractiveConfig configures an InteractiveCoordinator.
type InteractiveConfig struct {
	Clock        *hlc.Clock
	Decisions    DecisionStore
	Participants ParticipantStore

	Isolation IsolationLevel
	MaxGroups int
	MaxKeys   int
	MaxBytes  int64

	MaxUncertaintyRestarts int
	IntentConflictRetries  int
}

// BeginOptions allows per-transaction overrides on BeginWithOptions.
type BeginOptions struct {
	Isolation *IsolationLevel
	ReadCut   *hlc.ReadCut
}

// InteractiveCoordinator coordinates multi-statement interactive distributed
// transactions with HLC global MVCC read cuts and atomic 2-phase write-intent commits.
type InteractiveCoordinator struct {
	cfg        InteractiveConfig
	nextTxnID  atomic.Uint64
	activeMu   sync.Mutex
	activeTxns map[uint64]hlc.Timestamp
}

// NewInteractiveCoordinator validates cfg and constructs an InteractiveCoordinator.
func NewInteractiveCoordinator(cfg InteractiveConfig) (*InteractiveCoordinator, error) {
	if cfg.Clock == nil || cfg.Decisions == nil || cfg.Participants == nil {
		return nil, ErrInvalidConfig
	}
	if cfg.MaxGroups <= 0 {
		cfg.MaxGroups = DefaultMaxGroups
	}
	if cfg.MaxKeys <= 0 {
		cfg.MaxKeys = DefaultMaxKeys
	}
	if cfg.MaxBytes <= 0 {
		cfg.MaxBytes = DefaultMaxBytes
	}
	if cfg.MaxUncertaintyRestarts <= 0 {
		cfg.MaxUncertaintyRestarts = DefaultMaxUncertaintyRestarts
	}
	if cfg.IntentConflictRetries <= 0 {
		cfg.IntentConflictRetries = DefaultIntentConflictRetries
	}
	coord := &InteractiveCoordinator{
		cfg:        cfg,
		activeTxns: make(map[uint64]hlc.Timestamp),
	}
	if maxProvider, ok := cfg.Decisions.(interface{ MaxDecisionTxnID() uint64 }); ok {
		if maxID := maxProvider.MaxDecisionTxnID(); maxID > 0 {
			coord.advanceNextTxnID(maxID)
		}
	}
	return coord, nil
}

func (c *InteractiveCoordinator) advanceNextTxnID(minID uint64) {
	for {
		cur := c.nextTxnID.Load()
		if cur >= minID {
			return
		}
		if c.nextTxnID.CompareAndSwap(cur, minID) {
			return
		}
	}
}

func (c *InteractiveCoordinator) registerActive(txnID uint64, readTS hlc.Timestamp) {
	c.activeMu.Lock()
	c.activeTxns[txnID] = readTS
	c.activeMu.Unlock()
}

func (c *InteractiveCoordinator) updateActiveReadTS(txnID uint64, readTS hlc.Timestamp) {
	c.activeMu.Lock()
	if _, ok := c.activeTxns[txnID]; ok {
		c.activeTxns[txnID] = readTS
	}
	c.activeMu.Unlock()
}

func (c *InteractiveCoordinator) unregisterActive(txnID uint64) {
	c.activeMu.Lock()
	delete(c.activeTxns, txnID)
	c.activeMu.Unlock()
}

// ActiveTxnCount returns the number of currently open interactive transactions.
func (c *InteractiveCoordinator) ActiveTxnCount() int {
	c.activeMu.Lock()
	n := len(c.activeTxns)
	c.activeMu.Unlock()
	return n
}

// BegunTxnCount returns the total number of interactive transactions started
// through this coordinator (monotonically increasing).
func (c *InteractiveCoordinator) BegunTxnCount() uint64 {
	if c == nil {
		return 0
	}
	return c.nextTxnID.Load()
}

// SafeGCTimestamp computes the highest HLC timestamp that is safe for MVCC
// version garbage collection: no newer than the closed timestamp
// (now - maxOffset - retentionWindow) and bounded at or below the minimum
// ReadTS of all currently active transactions.
// Returns an empty Timestamp when no safe horizon can be established yet.
func (c *InteractiveCoordinator) SafeGCTimestamp(retentionWindow time.Duration) hlc.Timestamp {
	if c == nil || c.cfg.Clock == nil {
		return hlc.Timestamp{}
	}
	if retentionWindow < 0 {
		retentionWindow = 0
	}
	now := c.cfg.Clock.Now()
	maxOff := int64(c.cfg.Clock.MaxOffset())
	if maxOff < 0 {
		maxOff = 0
	}
	if now.WallTime <= maxOff || now.WallTime-maxOff <= int64(retentionWindow) {
		return hlc.Timestamp{}
	}
	safe := hlc.Timestamp{WallTime: now.WallTime - maxOff - int64(retentionWindow), Logical: 0}

	c.activeMu.Lock()
	for _, readTS := range c.activeTxns {
		if readTS.IsEmpty() {
			c.activeMu.Unlock()
			return hlc.Timestamp{}
		}
		if readTS.Less(safe) {
			safe = readTS
		}
	}
	c.activeMu.Unlock()
	return safe
}

// Clock returns the coordinator's Hybrid Logical Clock.
func (c *InteractiveCoordinator) Clock() *hlc.Clock {
	return c.cfg.Clock
}

// Participants returns the coordinator's shard participant store.
func (c *InteractiveCoordinator) Participants() ParticipantStore {
	return c.cfg.Participants
}

// Begin starts a new interactive distributed transaction with a fresh global
// HLC ReadCut spanning [ReadTS, ReadTS + MaxOffset].
func (c *InteractiveCoordinator) Begin(ctx context.Context) (*InteractiveTxn, error) {
	return c.BeginWithOptions(ctx, BeginOptions{})
}

// BeginWithOptions starts a new interactive distributed transaction with optional
// isolation level or explicit ReadCut (e.g., closed-timestamp follower read cut).
func (c *InteractiveCoordinator) BeginWithOptions(ctx context.Context, opts BeginOptions) (*InteractiveTxn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	cut := c.cfg.Clock.NewReadCut()
	if opts.ReadCut != nil {
		cut = *opts.ReadCut
	}
	iso := c.cfg.Isolation
	if opts.Isolation != nil {
		iso = *opts.Isolation
	}
	id := c.nextTxnID.Add(1)
	c.registerActive(id, cut.ReadTS)
	return &InteractiveTxn{
		coord:     c,
		id:        id,
		isolation: iso,
		readCut:   cut,
		state:     txnActive,
	}, nil
}

// Recover scans all unresolved durable coordinator decisions left behind by a
// previous process incarnation and resolves their participant intents:
//   - PENDING (in-doubt): transitions to ABORTED and aborts intents on all participants.
//   - COMMITTED: rolls forward intents on all participants at CommitTS.
//   - ABORTED: rolls back intents on all participants.
//
// When the DecisionStore implements DecisionResolutionStore, successfully
// resolved transactions are durably marked resolved so subsequent restarts
// do not re-drive them.
func (c *InteractiveCoordinator) Recover(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	var (
		decisions []DecisionRecord
		err       error
	)
	resStore, hasResStore := c.cfg.Decisions.(DecisionResolutionStore)
	if hasResStore {
		decisions, err = resStore.ListUnresolvedDecisions(ctx)
	} else if enum, ok := c.cfg.Decisions.(DecisionEnumerator); ok {
		decisions, err = enum.ListDecisions(ctx)
	} else {
		return nil
	}
	if err != nil {
		return err
	}
	slices.SortFunc(decisions, func(a, b DecisionRecord) int {
		switch {
		case a.TxnID < b.TxnID:
			return -1
		case a.TxnID > b.TxnID:
			return 1
		default:
			return 0
		}
	})
	var recoverErr error
	for _, rec := range decisions {
		c.advanceNextTxnID(rec.TxnID)
		if _, err := c.RecoverTransaction(ctx, rec.TxnID); err != nil {
			recoverErr = errors.Join(recoverErr, err)
			continue
		}
		if hasResStore {
			if err := resStore.MarkDecisionResolved(ctx, rec.TxnID); err != nil {
				recoverErr = errors.Join(recoverErr, err)
			}
		}
	}
	return recoverErr
}

// ResolveIntent resolves all write intents for txnID on groupID either forward
// (commit=true) or backward (commit=false).
func (c *InteractiveCoordinator) ResolveIntent(ctx context.Context, groupID uint64, txnID uint64, commitTS hlc.Timestamp, commit bool) error {
	return c.cfg.Participants.ResolveIntent(ctx, groupID, txnID, commitTS, commit)
}

// RecoverTransaction performs dead-coordinator recovery for txnID:
//   - If PENDING: atomically transitions PENDING -> ABORTED in DecisionStore, then
//     aborts intents on all participants (or rolls forward if a concurrent commit won).
//   - If COMMITTED: rolls forward intents on all participants at CommitTS.
//   - If ABORTED: rolls back intents on all participants.
//   - If not found: returns TxnDecisionUnknown, nil.
func (c *InteractiveCoordinator) RecoverTransaction(ctx context.Context, txnID uint64) (TxnDecisionStatus, error) {
	if err := ctx.Err(); err != nil {
		return TxnDecisionUnknown, err
	}
	rec, found, err := c.cfg.Decisions.GetDecision(ctx, txnID)
	if err != nil {
		return TxnDecisionUnknown, err
	}
	if !found {
		return TxnDecisionUnknown, nil
	}

	if rec.Status == TxnDecisionPending {
		abortRec := DecisionRecord{
			TxnID:        rec.TxnID,
			Status:       TxnDecisionAborted,
			CommitTS:     rec.CommitTS,
			Participants: rec.Participants,
		}
		if putErr := c.cfg.Decisions.PutDecision(ctx, abortRec); putErr != nil {
			if !errors.Is(putErr, ErrDecisionConflict) {
				return TxnDecisionUnknown, putErr
			}
			// Another coordinator or recovery won the race; re-read authoritative state.
			rec, found, err = c.cfg.Decisions.GetDecision(ctx, txnID)
			if err != nil {
				return TxnDecisionUnknown, err
			}
			if !found {
				return TxnDecisionUnknown, nil
			}
		} else {
			rec.Status = TxnDecisionAborted
		}
	}

	commit := rec.Status == TxnDecisionCommitted
	if err := c.resolveAllParticipants(ctx, rec.Participants, rec.TxnID, rec.CommitTS, commit); err != nil {
		return rec.Status, err
	}
	return rec.Status, nil
}

func (c *InteractiveCoordinator) resolveAllParticipants(ctx context.Context, groups []uint64, txnID uint64, commitTS hlc.Timestamp, commit bool) error {
	if len(groups) == 0 {
		return nil
	}
	if len(groups) == 1 {
		return c.cfg.Participants.ResolveIntent(ctx, groups[0], txnID, commitTS, commit)
	}
	var (
		wg       sync.WaitGroup
		errMu    sync.Mutex
		firstErr error
	)
	wg.Add(len(groups))
	for _, gid := range groups {
		go func(groupID uint64) {
			defer wg.Done()
			if err := c.cfg.Participants.ResolveIntent(ctx, groupID, txnID, commitTS, commit); err != nil {
				errMu.Lock()
				if firstErr == nil {
					firstErr = err
				}
				errMu.Unlock()
			}
		}(gid)
	}
	wg.Wait()
	return firstErr
}

type txnLifecycleState uint8

const (
	txnActive txnLifecycleState = iota
	txnCommitted
	txnAborted
)

type stagedWrite struct {
	op    WriteOp
	key   []byte
	value []byte
}

func (w stagedWrite) byteSize() int64 {
	if w.op == WriteOpDelete {
		return int64(len(w.key))
	}
	return int64(len(w.key)) + int64(len(w.value))
}

type writeLogEntry struct {
	groupID uint64
	keyStr  string
	existed bool
	prev    stagedWrite
}

type readLogEntry struct {
	groupID uint64
	keyStr  string
}

type savepointEntry struct {
	name        string
	writeLogLen int
	readLogLen  int
}

// InteractiveTxn is an active multi-statement distributed transaction spanning
// up to MaxGroups independent shard/Raft groups.
type InteractiveTxn struct {
	mu            sync.Mutex
	coord         *InteractiveCoordinator
	id            uint64
	isolation     IsolationLevel
	readCut       hlc.ReadCut
	state         txnLifecycleState
	maxConflictTS hlc.Timestamp

	writes     map[uint64]map[string]stagedWrite
	readSet    map[uint64]map[string]struct{}
	writeLog   []writeLogEntry
	readLog    []readLogEntry
	savepoints []savepointEntry

	writeKeys  int
	readKeys   int
	writeBytes int64
}

// ID returns the unique transaction identifier.
func (t *InteractiveTxn) ID() uint64 {
	return t.id
}

// ReadCut returns the transaction's current global MVCC ReadCut.
func (t *InteractiveTxn) ReadCut() hlc.ReadCut {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.readCut
}

// Isolation returns the transaction's configured isolation level.
func (t *InteractiveTxn) Isolation() IsolationLevel {
	return t.isolation
}

// IsClean reports whether the transaction is active and has neither staged
// writes nor recorded reads.
func (t *InteractiveTxn) IsClean() bool {
	t.mu.Lock()
	clean := t.state == txnActive && len(t.writes) == 0 && len(t.readSet) == 0
	t.mu.Unlock()
	return clean
}

func (t *InteractiveTxn) hasGroupLocked(groupID uint64) bool {
	if t.writes != nil {
		if _, ok := t.writes[groupID]; ok {
			return true
		}
	}
	if t.readSet != nil {
		if _, ok := t.readSet[groupID]; ok {
			return true
		}
	}
	return false
}

func (t *InteractiveTxn) groupCountLocked() int {
	n := len(t.writes)
	for gid := range t.readSet {
		if _, inWrites := t.writes[gid]; !inWrites {
			n++
		}
	}
	return n
}

func (t *InteractiveTxn) recordReadLocked(groupID uint64, key []byte) error {
	kstr := string(key)
	if t.readSet != nil {
		if gset, ok := t.readSet[groupID]; ok {
			if _, exists := gset[kstr]; exists {
				return nil
			}
		}
	}
	if !t.hasGroupLocked(groupID) && t.groupCountLocked() >= t.coord.cfg.MaxGroups {
		return ErrTxnLimitExceeded
	}
	if t.writeKeys+t.readKeys >= t.coord.cfg.MaxKeys {
		return ErrTxnLimitExceeded
	}
	if t.readSet == nil {
		t.readSet = make(map[uint64]map[string]struct{})
	}
	gset := t.readSet[groupID]
	if gset == nil {
		gset = make(map[string]struct{})
		t.readSet[groupID] = gset
	}
	gset[kstr] = struct{}{}
	t.readKeys++
	t.readLog = append(t.readLog, readLogEntry{groupID: groupID, keyStr: kstr})
	return nil
}

// Read reads key from groupID under the transaction's global MVCC ReadCut.
// Own staged writes are observed first (read-your-writes). When a storage read
// encounters ReadUncertainRestart, ReadTS is bumped in-place if no prior reads
// or writes have occurred; otherwise ErrTxnRestartRequired is returned.
func (t *InteractiveTxn) Read(ctx context.Context, groupID uint64, key []byte) ([]byte, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	if t.state != txnActive {
		return nil, false, ErrTxnClosed
	}

	// 1. Read-your-writes: check local staged buffer first.
	if t.writes != nil {
		if gw, ok := t.writes[groupID]; ok {
			if staged, exists := gw[string(key)]; exists {
				if staged.op == WriteOpDelete {
					return nil, false, nil
				}
				return bytes.Clone(staged.value), true, nil
			}
		}
	}

	// 2. Read shard MVCC state at t.readCut, handling intent conflicts and uncertainty restarts.
	uncertaintyRestarts := 0
	intentRetries := 0

	for {
		res, err := t.coord.cfg.Participants.ReadMVCC(ctx, groupID, key, t.readCut, t.id)
		if err != nil {
			return nil, false, err
		}

		if res.IntentConflict {
			resolved, resolveErr := t.tryResolveConflictingIntent(ctx, groupID, res.ConflictTxnID, res.VersionTS)
			if resolveErr != nil {
				return nil, false, resolveErr
			}
			if resolved && intentRetries < t.coord.cfg.IntentConflictRetries {
				intentRetries++
				continue
			}
			t.bumpConflictTSLocked(res.VersionTS)
			return nil, false, &WriteConflictError{
				GroupID:       groupID,
				Key:           bytes.Clone(key),
				ConflictTxnID: res.ConflictTxnID,
				ConflictTS:    res.VersionTS,
			}
		}

		if res.Decision == hlc.ReadUncertainRestart {
			// Best-effort HLC causal update so future transactions advance past observedTS.
			_, _ = t.coord.cfg.Clock.Update(res.VersionTS)
			t.bumpConflictTSLocked(res.VersionTS)

			// Only safe to bump ReadTS in-place if this transaction has not yet
			// observed any prior storage reads or staged any writes.
			if len(t.readLog) == 0 && len(t.writes) == 0 && uncertaintyRestarts < t.coord.cfg.MaxUncertaintyRestarts {
				nextCut := t.readCut.Restart(res.VersionTS)
				if !nextCut.ReadTS.Equal(t.readCut.ReadTS) {
					t.readCut = nextCut
					t.coord.updateActiveReadTS(t.id, t.readCut.ReadTS)
					uncertaintyRestarts++
					continue
				}
			}
			return nil, false, &RestartRequiredError{
				GroupID:    groupID,
				ObservedTS: res.VersionTS,
			}
		}

		// ReadVisible: record key in readSet for serializable commit validation.
		if err := t.recordReadLocked(groupID, key); err != nil {
			return nil, false, err
		}
		if !res.Found {
			return nil, false, nil
		}
		return bytes.Clone(res.Value), true, nil
	}
}

func (t *InteractiveTxn) tryResolveConflictingIntent(ctx context.Context, groupID uint64, conflictTxnID uint64, intentTS hlc.Timestamp) (bool, error) {
	if conflictTxnID == 0 {
		return false, nil
	}
	rec, found, err := t.coord.cfg.Decisions.GetDecision(ctx, conflictTxnID)
	if err != nil {
		return false, err
	}
	if !found || rec.Status == TxnDecisionPending {
		return false, nil
	}
	commit := rec.Status == TxnDecisionCommitted
	ts := rec.CommitTS
	if ts.IsEmpty() {
		ts = intentTS
	}
	if err := t.coord.cfg.Participants.ResolveIntent(ctx, groupID, conflictTxnID, ts, commit); err != nil {
		return false, err
	}
	return true, nil
}

func (t *InteractiveTxn) bumpConflictTSLocked(ts hlc.Timestamp) {
	if t.maxConflictTS.Less(ts) {
		t.maxConflictTS = ts
	}
}

// KeyValue holds a single key-value pair returned by InteractiveTxn.ScanPrefix.
type KeyValue struct {
	Key   []byte
	Value []byte
}

// ScanPrefix returns all live key-value pairs in groupID whose keys begin with
// prefix, visible at the transaction's global MVCC ReadCut merged with own
// staged writes. Every candidate key is read through Read so MVCC visibility,
// intent resolution, uncertainty restarts, and Serializable read-set tracking
// are enforced uniformly.
func (t *InteractiveTxn) ScanPrefix(ctx context.Context, groupID uint64, prefix []byte) ([]KeyValue, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	t.mu.Lock()
	if t.state != txnActive {
		t.mu.Unlock()
		return nil, ErrTxnClosed
	}
	var stagedKeys [][]byte
	if t.writes != nil {
		if gw, ok := t.writes[groupID]; ok {
			for kstr := range gw {
				if len(prefix) == 0 || (len(kstr) >= len(prefix) && kstr[:len(prefix)] == string(prefix)) {
					stagedKeys = append(stagedKeys, []byte(kstr))
				}
			}
		}
	}
	participants := t.coord.cfg.Participants
	t.mu.Unlock()

	var remoteKeys [][]byte
	if scanner, ok := participants.(ParticipantKeyScanner); ok {
		var err error
		remoteKeys, err = scanner.ScanKeys(ctx, groupID, prefix)
		if err != nil {
			return nil, err
		}
	}

	allKeys := make([][]byte, 0, len(remoteKeys)+len(stagedKeys))
	allKeys = append(allKeys, remoteKeys...)
	allKeys = append(allKeys, stagedKeys...)
	if len(allKeys) == 0 {
		return nil, nil
	}
	slices.SortFunc(allKeys, bytes.Compare)

	results := make([]KeyValue, 0, len(allKeys))
	var prev []byte
	for i, key := range allKeys {
		if i > 0 && bytes.Equal(prev, key) {
			continue
		}
		prev = key
		val, found, err := t.Read(ctx, groupID, key)
		if err != nil {
			return nil, err
		}
		if found {
			results = append(results, KeyValue{Key: bytes.Clone(key), Value: val})
		}
	}
	return results, nil
}

// Put stages a key-value write on groupID within the active transaction.
func (t *InteractiveTxn) Put(ctx context.Context, groupID uint64, key, value []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return t.stageLocalWrite(groupID, WriteOpPut, key, value)
}

// Delete stages a key deletion (tombstone) on groupID within the active transaction.
func (t *InteractiveTxn) Delete(ctx context.Context, groupID uint64, key []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return t.stageLocalWrite(groupID, WriteOpDelete, key, nil)
}

func (t *InteractiveTxn) stageLocalWrite(groupID uint64, op WriteOp, key, value []byte) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.state != txnActive {
		return ErrTxnClosed
	}

	kstr := string(key)
	var prev stagedWrite
	var existed bool
	if t.writes != nil {
		if gw, ok := t.writes[groupID]; ok {
			prev, existed = gw[kstr]
		}
	}

	var next stagedWrite
	next.op = op
	next.key = bytes.Clone(key)
	if op == WriteOpPut {
		next.value = bytes.Clone(value)
	}

	var oldBytes int64
	if existed {
		oldBytes = prev.byteSize()
	} else {
		if !t.hasGroupLocked(groupID) && t.groupCountLocked() >= t.coord.cfg.MaxGroups {
			return ErrTxnLimitExceeded
		}
		if t.writeKeys+t.readKeys >= t.coord.cfg.MaxKeys {
			return ErrTxnLimitExceeded
		}
	}

	newBytes := t.writeBytes - oldBytes + next.byteSize()
	if newBytes > t.coord.cfg.MaxBytes {
		return ErrTxnLimitExceeded
	}

	if t.writes == nil {
		t.writes = make(map[uint64]map[string]stagedWrite)
	}
	gw := t.writes[groupID]
	if gw == nil {
		gw = make(map[string]stagedWrite)
		t.writes[groupID] = gw
	}
	gw[kstr] = next
	if !existed {
		t.writeKeys++
	}
	t.writeBytes = newBytes
	t.writeLog = append(t.writeLog, writeLogEntry{
		groupID: groupID,
		keyStr:  kstr,
		existed: existed,
		prev:    prev,
	})
	return nil
}

// Savepoint creates a named savepoint over the transaction's multi-shard staged
// writes and read set. Duplicate names shadow earlier savepoints per SQL semantics.
func (t *InteractiveTxn) Savepoint(name string) error {
	if name == "" {
		return ErrInvalidSavepoint
	}
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.state != txnActive {
		return ErrTxnClosed
	}
	t.savepoints = append(t.savepoints, savepointEntry{
		name:        name,
		writeLogLen: len(t.writeLog),
		readLogLen:  len(t.readLog),
	})
	return nil
}

// RollbackTo rolls back all staged writes and reads performed after the most
// recent savepoint with the given name. The named savepoint itself remains active
// while any nested savepoints created after it are discarded.
func (t *InteractiveTxn) RollbackTo(name string) error {
	if name == "" {
		return ErrInvalidSavepoint
	}
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.state != txnActive {
		return ErrTxnClosed
	}
	idx := -1
	for i := len(t.savepoints) - 1; i >= 0; i-- {
		if t.savepoints[i].name == name {
			idx = i
			break
		}
	}
	if idx < 0 {
		return ErrSavepointNotFound
	}
	sp := t.savepoints[idx]

	// Undo staged writes back to sp.writeLogLen.
	for i := len(t.writeLog) - 1; i >= sp.writeLogLen; i-- {
		entry := t.writeLog[i]
		gw := t.writes[entry.groupID]
		cur := gw[entry.keyStr]
		if entry.existed {
			gw[entry.keyStr] = entry.prev
			t.writeBytes += entry.prev.byteSize() - cur.byteSize()
		} else {
			delete(gw, entry.keyStr)
			t.writeKeys--
			t.writeBytes -= cur.byteSize()
			if len(gw) == 0 {
				delete(t.writes, entry.groupID)
			}
		}
	}
	clear(t.writeLog[sp.writeLogLen:])
	t.writeLog = t.writeLog[:sp.writeLogLen]

	// Undo tracked reads back to sp.readLogLen.
	for i := len(t.readLog) - 1; i >= sp.readLogLen; i-- {
		entry := t.readLog[i]
		if gset, ok := t.readSet[entry.groupID]; ok {
			if _, exists := gset[entry.keyStr]; exists {
				delete(gset, entry.keyStr)
				t.readKeys--
				if len(gset) == 0 {
					delete(t.readSet, entry.groupID)
				}
			}
		}
	}
	clear(t.readLog[sp.readLogLen:])
	t.readLog = t.readLog[:sp.readLogLen]

	// Keep sp itself active; discard nested savepoints after idx.
	clear(t.savepoints[idx+1:])
	t.savepoints = t.savepoints[:idx+1]
	return nil
}

// ReleaseSavepoint destroys the most recent savepoint with the given name and
// any nested savepoints created after it without rolling back their changes.
func (t *InteractiveTxn) ReleaseSavepoint(name string) error {
	if name == "" {
		return ErrInvalidSavepoint
	}
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.state != txnActive {
		return ErrTxnClosed
	}
	idx := -1
	for i := len(t.savepoints) - 1; i >= 0; i-- {
		if t.savepoints[i].name == name {
			idx = i
			break
		}
	}
	if idx < 0 {
		return ErrSavepointNotFound
	}
	clear(t.savepoints[idx:])
	t.savepoints = t.savepoints[:idx]
	return nil
}

// Rollback aborts the active transaction and discards all staged state.
// Rolling back an already-aborted transaction is idempotent.
func (t *InteractiveTxn) Rollback(ctx context.Context) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	switch t.state {
	case txnAborted:
		return nil
	case txnCommitted:
		return ErrTxnClosed
	default:
		t.clearLocalStateLocked()
		t.state = txnAborted
		t.coord.unregisterActive(t.id)
		return nil
	}
}

func (t *InteractiveTxn) clearLocalStateLocked() {
	t.writes = nil
	t.readSet = nil
	t.writeLog = nil
	t.readLog = nil
	t.savepoints = nil
	t.writeKeys = 0
	t.readKeys = 0
	t.writeBytes = 0
}

// Commit atomically commits the interactive distributed transaction across all
// dirty shard groups using either the single-shard fast path or the 2-phase
// parallel-commit write-intent protocol.
func (t *InteractiveTxn) Commit(ctx context.Context) (hlc.Timestamp, error) {
	if err := ctx.Err(); err != nil {
		return hlc.Timestamp{}, err
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	if t.state != txnActive {
		return hlc.Timestamp{}, ErrTxnClosed
	}
	defer t.coord.unregisterActive(t.id)

	// Read-only fast path: MVCC snapshot consistency was already enforced on every Read.
	if len(t.writes) == 0 {
		t.clearLocalStateLocked()
		t.state = txnCommitted
		return t.readCut.ReadTS, nil
	}

	minCommitTS := t.readCut.ReadTS.Next()
	if !t.maxConflictTS.IsEmpty() {
		if nextConflict := t.maxConflictTS.Next(); minCommitTS.Less(nextConflict) {
			minCommitTS = nextConflict
		}
	}
	commitTS := maxTimestamp(minCommitTS, t.coord.cfg.Clock.Now(), hlc.Timestamp{})

	// Collect sorted dirty groups using stack buffer for common small transactions.
	var dirtyBuf [8]uint64
	dirtyGroups := dirtyBuf[:0]
	for gid := range t.writes {
		dirtyGroups = append(dirtyGroups, gid)
	}
	if len(dirtyGroups) > 1 {
		slices.Sort(dirtyGroups)
	}

	// Single-shard 1PC fast path when all writes and (if serializable) all reads
	// target the same single shard group and the participant supports atomic 1PC.
	if len(dirtyGroups) == 1 && t.canUseSingleGroupFastPathLocked(dirtyGroups[0]) {
		if committer, ok := t.coord.cfg.Participants.(SingleGroupCommitter); ok {
			gid := dirtyGroups[0]
			var intentsBuf [8]WriteIntent
			intents := t.collectGroupIntentsLocked(gid, intentsBuf[:0])

			var readKeysBuf [8][]byte
			var readKeys [][]byte
			if t.isolation == IsolationSerializable {
				readKeys = t.collectGroupReadKeysLocked(gid, readKeysBuf[:0])
			}

			if err := committer.CommitSingleGroup(ctx, gid, t.id, t.readCut.ReadTS, commitTS, readKeys, intents); err != nil {
				t.observeConflictError(err)
				t.clearLocalStateLocked()
				t.state = txnAborted
				return hlc.Timestamp{}, err
			}
			t.clearLocalStateLocked()
			t.state = txnCommitted
			return commitTS, nil
		}
	}

	// Multi-shard Atomic 2-Phase Parallel-Commit / Write-Intent Protocol.
	// Phase 0: Durably record PENDING decision with exact sorted participant list.
	participantsCopy := slices.Clone(dirtyGroups)
	pendingRec := DecisionRecord{
		TxnID:        t.id,
		Status:       TxnDecisionPending,
		CommitTS:     commitTS,
		Participants: participantsCopy,
	}
	if err := t.coord.cfg.Decisions.PutDecision(ctx, pendingRec); err != nil {
		t.clearLocalStateLocked()
		t.state = txnAborted
		return hlc.Timestamp{}, err
	}

	// Phase 1: Stage intents on all dirty groups + validate read set in parallel.
	if err := t.executePhase1Locked(ctx, dirtyGroups, commitTS); err != nil {
		t.observeConflictError(err)
		cleanupCtx := context.WithoutCancel(ctx)
		abortRec := DecisionRecord{
			TxnID:        t.id,
			Status:       TxnDecisionAborted,
			CommitTS:     commitTS,
			Participants: participantsCopy,
		}
		_ = t.coord.cfg.Decisions.PutDecision(cleanupCtx, abortRec)
		if resolveErr := t.coord.resolveAllParticipants(cleanupCtx, dirtyGroups, t.id, commitTS, false); resolveErr == nil {
			t.coord.markDecisionResolvedBestEffort(cleanupCtx, t.id)
		}
		t.clearLocalStateLocked()
		t.state = txnAborted
		return hlc.Timestamp{}, err
	}

	// Phase 2: Atomic durable commit point (PENDING -> COMMITTED).
	commitRec := DecisionRecord{
		TxnID:        t.id,
		Status:       TxnDecisionCommitted,
		CommitTS:     commitTS,
		Participants: participantsCopy,
	}
	if err := t.coord.cfg.Decisions.PutDecision(ctx, commitRec); err != nil {
		cleanupCtx := context.WithoutCancel(ctx)
		if !errors.Is(err, ErrDecisionConflict) {
			// The commit write failed with a non-conflict error (e.g. timeout/I/O).
			// The DecisionStore may or may not have durably persisted COMMITTED.
			// Attempt to seal ABORTED; only resolve intents backward if ABORTED is
			// durably confirmed.
			abortRec := DecisionRecord{
				TxnID:        t.id,
				Status:       TxnDecisionAborted,
				CommitTS:     commitTS,
				Participants: participantsCopy,
			}
			abortErr := t.coord.cfg.Decisions.PutDecision(cleanupCtx, abortRec)
			if abortErr == nil {
				if resolveErr := t.coord.resolveAllParticipants(cleanupCtx, dirtyGroups, t.id, commitTS, false); resolveErr == nil {
					t.coord.markDecisionResolvedBestEffort(cleanupCtx, t.id)
				}
				t.clearLocalStateLocked()
				t.state = txnAborted
				return hlc.Timestamp{}, err
			}
			if !errors.Is(abortErr, ErrDecisionConflict) {
				// Durable outcome is unknown (DecisionStore unreachable).
				// Leave intents intact for RecoverTransaction to resolve deterministically.
				t.clearLocalStateLocked()
				t.state = txnAborted
				return hlc.Timestamp{}, err
			}
		}

		// A conflicting terminal decision already exists; consult the authoritative state.
		if existing, found, getErr := t.coord.cfg.Decisions.GetDecision(cleanupCtx, t.id); getErr == nil && found {
			switch existing.Status {
			case TxnDecisionCommitted:
				if resolveErr := t.coord.resolveAllParticipants(cleanupCtx, dirtyGroups, t.id, existing.CommitTS, true); resolveErr == nil {
					t.coord.markDecisionResolvedBestEffort(cleanupCtx, t.id)
				}
				t.clearLocalStateLocked()
				t.state = txnCommitted
				return existing.CommitTS, nil
			case TxnDecisionAborted:
				if resolveErr := t.coord.resolveAllParticipants(cleanupCtx, dirtyGroups, t.id, commitTS, false); resolveErr == nil {
					t.coord.markDecisionResolvedBestEffort(cleanupCtx, t.id)
				}
			}
		}
		// If GetDecision failed or status was not terminal, leave intents intact for RecoverTransaction.
		t.clearLocalStateLocked()
		t.state = txnAborted
		return hlc.Timestamp{}, err
	}

	// Phase 3: Transaction is durably COMMITTED; resolve intents forward across all participants.
	// Use WithoutCancel so a late caller timeout cannot leave intents unresolved after commit.
	resolveCtx := context.WithoutCancel(ctx)
	if resolveErr := t.coord.resolveAllParticipants(resolveCtx, dirtyGroups, t.id, commitTS, true); resolveErr == nil {
		t.coord.markDecisionResolvedBestEffort(resolveCtx, t.id)
	}
	t.clearLocalStateLocked()
	t.state = txnCommitted
	return commitTS, nil
}

func (c *InteractiveCoordinator) markDecisionResolvedBestEffort(ctx context.Context, txnID uint64) {
	if resStore, ok := c.cfg.Decisions.(DecisionResolutionStore); ok {
		_ = resStore.MarkDecisionResolved(ctx, txnID)
	}
}

func (t *InteractiveTxn) canUseSingleGroupFastPathLocked(dirtyGroup uint64) bool {
	if t.isolation != IsolationSerializable || len(t.readSet) == 0 {
		return true
	}
	if len(t.readSet) > 1 {
		return false
	}
	_, ok := t.readSet[dirtyGroup]
	return ok
}

func (t *InteractiveTxn) collectGroupIntentsLocked(groupID uint64, dst []WriteIntent) []WriteIntent {
	gw := t.writes[groupID]
	for _, w := range gw {
		dst = append(dst, WriteIntent{
			Op:    w.op,
			Key:   w.key,
			Value: w.value,
		})
	}
	return dst
}

func (t *InteractiveTxn) collectGroupReadKeysLocked(groupID uint64, dst [][]byte) [][]byte {
	gset := t.readSet[groupID]
	for k := range gset {
		dst = append(dst, []byte(k))
	}
	return dst
}

func (t *InteractiveTxn) executePhase1Locked(ctx context.Context, dirtyGroups []uint64, commitTS hlc.Timestamp) error {
	// Phase 1a: Stage write intents across all dirty groups in parallel.
	// Staging MUST complete before read-set validation so concurrent write-skew
	// transactions are guaranteed to observe each other's intents or commits.
	if len(dirtyGroups) == 1 {
		var intentsBuf [8]WriteIntent
		intents := t.collectGroupIntentsLocked(dirtyGroups[0], intentsBuf[:0])
		if err := t.coord.cfg.Participants.StageIntents(ctx, dirtyGroups[0], t.id, t.readCut.ReadTS, commitTS, intents); err != nil {
			return err
		}
	} else {
		var (
			wg       sync.WaitGroup
			errMu    sync.Mutex
			firstErr error
		)
		wg.Add(len(dirtyGroups))
		for _, gid := range dirtyGroups {
			intents := t.collectGroupIntentsLocked(gid, make([]WriteIntent, 0, len(t.writes[gid])))
			go func(groupID uint64, batch []WriteIntent) {
				defer wg.Done()
				if err := t.coord.cfg.Participants.StageIntents(ctx, groupID, t.id, t.readCut.ReadTS, commitTS, batch); err != nil {
					errMu.Lock()
					if firstErr == nil {
						firstErr = err
					}
					errMu.Unlock()
				}
			}(gid, intents)
		}
		wg.Wait()
		if firstErr != nil {
			return firstErr
		}
	}

	// Phase 1b: For Serializable isolation, validate all read keys across all
	// read groups in parallel after all write intents are durably staged.
	if t.isolation != IsolationSerializable || len(t.readSet) == 0 {
		return nil
	}
	if len(t.readSet) == 1 {
		for gid := range t.readSet {
			var keysBuf [8][]byte
			keys := t.collectGroupReadKeysLocked(gid, keysBuf[:0])
			return t.coord.cfg.Participants.ValidateReads(ctx, gid, t.id, t.readCut.ReadTS, commitTS, keys)
		}
	}

	var (
		wg       sync.WaitGroup
		errMu    sync.Mutex
		firstErr error
	)
	wg.Add(len(t.readSet))
	for gid := range t.readSet {
		keys := t.collectGroupReadKeysLocked(gid, make([][]byte, 0, len(t.readSet[gid])))
		go func(groupID uint64, readKeys [][]byte) {
			defer wg.Done()
			if err := t.coord.cfg.Participants.ValidateReads(ctx, groupID, t.id, t.readCut.ReadTS, commitTS, readKeys); err != nil {
				errMu.Lock()
				if firstErr == nil {
					firstErr = err
				}
				errMu.Unlock()
			}
		}(gid, keys)
	}
	wg.Wait()
	return firstErr
}

func (t *InteractiveTxn) observeConflictError(err error) {
	var wce *WriteConflictError
	if errors.As(err, &wce) && !wce.ConflictTS.IsEmpty() {
		_, _ = t.coord.cfg.Clock.Update(wce.ConflictTS)
	}
}

func maxTimestamp(a, b, c hlc.Timestamp) hlc.Timestamp {
	out := a
	if out.Less(b) {
		out = b
	}
	if out.Less(c) {
		out = c
	}
	return out
}
