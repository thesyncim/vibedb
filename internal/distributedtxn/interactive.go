package distributedtxn

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"slices"
	"sync"
	"unsafe"
)

// DefaultMaxBytes bounds the bytes one interactive transaction may stage in
// its workspace (keys, buffered values and the preimages its writes are
// guarded by). The commit-time request bounds are smaller and are enforced by
// the caller at every statement; this cap only keeps a single statement from
// staging an unbounded amount before that check runs.
const DefaultMaxBytes int64 = 64 << 20

var (
	// ErrTxnClosed is returned when operating on an already committed or rolled-back transaction.
	ErrTxnClosed = errors.New("distributed transaction is already closed")

	// ErrSavepointNotFound is returned when RollbackTo or ReleaseSavepoint
	// references a savepoint name that does not exist in the active transaction.
	ErrSavepointNotFound = errors.New("distributed transaction savepoint not found")

	// ErrInvalidSavepoint is returned when a savepoint name is empty.
	ErrInvalidSavepoint = errors.New("distributed transaction savepoint name must not be empty")

	// ErrTxnLimitExceeded is returned when a transaction exceeds a size bound.
	ErrTxnLimitExceeded = errors.New("distributed transaction resource limit exceeded")

	// ErrInvalidConfig is returned when a transaction is constructed without
	// its required dependencies.
	ErrInvalidConfig = errors.New("distributed transaction configuration is invalid")

	// ErrWriteConflict reports that a row the transaction wrote changed
	// between the transaction's read of it and its commit.
	ErrWriteConflict = errors.New("distributed transaction write conflict")

	// ErrSerializationFailure reports that a row a SERIALIZABLE transaction
	// read changed before the transaction could commit.
	ErrSerializationFailure = errors.New("distributed transaction serialization failure")
)

// IsolationLevel selects what an interactive transaction validates at commit.
type IsolationLevel uint8

const (
	// IsolationReadCommitted guards only the rows the transaction writes: each
	// write commits only if the row still holds the value the transaction last
	// observed for it. Reads are not validated.
	IsolationReadCommitted IsolationLevel = iota + 1
	// IsolationSerializable additionally validates every row read by exact
	// primary key: the commit fails unless each still holds the value first
	// observed. Scans and predicate reads cannot be validated; the caller
	// refuses them.
	IsolationSerializable
)

// WriteOp is the buffered operation on one key.
type WriteOp uint8

const (
	// WriteOpNone marks a key that was only read (and is validated).
	WriteOpNone WriteOp = iota
	WriteOpPut
	WriteOpDelete
)

// Observation is the compare token for one observed row: absent, or present
// with the exact value length and SHA-256 digest.
type Observation struct {
	Found  bool
	Length uint64
	Digest [sha256.Size]byte
}

// Observe returns the token for value when found.
func Observe(value []byte, found bool) Observation {
	if !found {
		return Observation{}
	}
	return Observation{Found: true, Length: uint64(len(value)), Digest: sha256.Sum256(value)}
}

// KeyReader reads the latest committed value of one key.
type KeyReader interface {
	ReadKey(ctx context.Context, key []byte) (value []byte, found bool, err error)
}

// InteractiveConfig configures one interactive transaction.
type InteractiveConfig struct {
	Reader    KeyReader
	Isolation IsolationLevel
	// MaxBytes bounds the workspace; zero selects DefaultMaxBytes.
	MaxBytes int64
}

// Preimage is the row a statement observed before writing it: absent, or
// present with its document. The preimage of a key's first write is the value
// the write is guarded by at commit and the document whose index entries the
// commit replaces.
type Preimage struct {
	Found bool
	Value []byte
}

// CommitEntry is the net effect of the transaction on one key.
type CommitEntry struct {
	Key []byte
	// Op is the final buffered operation; WriteOpNone for a validated read.
	Op    WriteOp
	Value []byte
	// Preimage is set when Op != WriteOpNone.
	Preimage Preimage
	// Validated reports a SERIALIZABLE read whose Token must still hold at
	// commit. A written key's guard is its preimage.
	Validated bool
	Token     Observation
}

type arenaSpan struct {
	off    uint32
	length uint32
}

type txnEntry struct {
	key       arenaSpan
	op        WriteOp
	value     arenaSpan
	preFound  bool
	pre       arenaSpan
	validated bool
	token     Observation
}

type undoEntry struct {
	index int
	prev  txnEntry
}

type savepointEntry struct {
	name       string
	undoLen    int
	entriesLen int
	arenaLen   int
}

type txnLifecycleState uint8

const (
	txnActive txnLifecycleState = iota
	txnClosed
)

type txnWorkspace struct {
	arena      []byte
	entries    []txnEntry
	index      map[string]int
	undo       []undoEntry
	savepoints []savepointEntry
	// dirty holds the keys whose net entry changed since the last
	// TakeDirty, so a caller can maintain per-key derived state without
	// rescanning every entry.
	dirty map[string]struct{}
}

func (ws *txnWorkspace) reset() {
	if cap(ws.arena) > 256<<10 {
		ws.arena = nil
	} else {
		ws.arena = ws.arena[:0]
	}
	if cap(ws.entries) > 256 {
		ws.entries = nil
	} else {
		ws.entries = ws.entries[:0]
	}
	if len(ws.index) > 256 {
		ws.index = nil
	} else {
		clear(ws.index)
	}
	if cap(ws.undo) > 256 {
		ws.undo = nil
	} else {
		ws.undo = ws.undo[:0]
	}
	clear(ws.savepoints)
	ws.savepoints = ws.savepoints[:0]
	if len(ws.dirty) > 256 {
		ws.dirty = nil
	} else {
		clear(ws.dirty)
	}
}

func (ws *txnWorkspace) markDirty(key []byte) {
	if ws.dirty == nil {
		ws.dirty = make(map[string]struct{})
	}
	ws.dirty[string(key)] = struct{}{}
}

func (ws *txnWorkspace) appendBytes(b []byte) arenaSpan {
	if len(b) == 0 {
		return arenaSpan{}
	}
	off := uint32(len(ws.arena))
	ws.arena = append(ws.arena, b...)
	return arenaSpan{off: off, length: uint32(len(b))}
}

func (ws *txnWorkspace) slice(s arenaSpan) []byte {
	if s.length == 0 {
		return nil
	}
	end := s.off + s.length
	return ws.arena[s.off:end:end]
}

var txnWorkspacePool = sync.Pool{New: func() any { return &txnWorkspace{} }}

// InteractiveTxn is the workspace of one multi-statement transaction: its
// write buffer, the preimage each written key is guarded by, the read tokens a
// SERIALIZABLE transaction validates, and savepoints over all three. It holds
// no commit protocol; the caller lowers its entries to one durable request.
type InteractiveTxn struct {
	mu        sync.Mutex
	reader    KeyReader
	isolation IsolationLevel
	maxBytes  int64
	state     txnLifecycleState
	ws        *txnWorkspace
}

// NewInteractiveTxn starts an empty transaction workspace.
func NewInteractiveTxn(cfg InteractiveConfig) (*InteractiveTxn, error) {
	if cfg.Reader == nil ||
		(cfg.Isolation != IsolationReadCommitted && cfg.Isolation != IsolationSerializable) {
		return nil, ErrInvalidConfig
	}
	maxBytes := cfg.MaxBytes
	if maxBytes <= 0 {
		maxBytes = DefaultMaxBytes
	}
	if maxBytes > 1<<32-1 {
		maxBytes = 1<<32 - 1
	}
	return &InteractiveTxn{reader: cfg.Reader, isolation: cfg.Isolation, maxBytes: maxBytes}, nil
}

// Isolation returns the transaction's isolation level.
func (t *InteractiveTxn) Isolation() IsolationLevel { return t.isolation }

// IsClean reports whether the transaction is active and holds no write and no
// validated read.
func (t *InteractiveTxn) IsClean() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.state == txnActive && (t.ws == nil || len(t.ws.entries) == 0)
}

func (t *InteractiveTxn) workspaceLocked() *txnWorkspace {
	if t.ws == nil {
		t.ws = txnWorkspacePool.Get().(*txnWorkspace)
		if t.ws.index == nil {
			t.ws.index = make(map[string]int)
		}
	}
	return t.ws
}

// undoEntryBytes and txnEntryBytes are what one undo record and one entry
// cost the workspace; both count against MaxBytes with the arena.
const (
	undoEntryBytes = int(unsafe.Sizeof(undoEntry{}))
	txnEntryBytes  = int(unsafe.Sizeof(txnEntry{}))
)

func (t *InteractiveTxn) roomLocked(add int) error {
	cur := 0
	if t.ws != nil {
		cur = len(t.ws.arena) + len(t.ws.undo)*undoEntryBytes + len(t.ws.entries)*txnEntryBytes
	}
	// The change being staged may log one undo record and add one entry.
	add += undoEntryBytes + txnEntryBytes
	if add < 0 || int64(cur)+int64(add) > t.maxBytes {
		return ErrTxnLimitExceeded
	}
	return nil
}

func (t *InteractiveTxn) findLocked(key []byte) int {
	if t.ws == nil {
		return -1
	}
	if index, ok := t.ws.index[string(key)]; ok {
		return index
	}
	return -1
}

// entryLocked returns the index of key's entry, creating it (and logging the
// creation for savepoint undo) when absent; otherwise it logs the entry's
// current state so a rollback restores it.
func (t *InteractiveTxn) entryLocked(key []byte) int {
	ws := t.workspaceLocked()
	ws.markDirty(key)
	if index, ok := ws.index[string(key)]; ok {
		ws.undo = append(ws.undo, undoEntry{index: index, prev: ws.entries[index]})
		return index
	}
	index := len(ws.entries)
	ws.entries = append(ws.entries, txnEntry{key: ws.appendBytes(key)})
	ws.index[string(key)] = index
	return index
}

// Read returns the transaction's view of key. A buffered write is returned
// first (read-your-writes). Otherwise the latest committed value is read; in
// SERIALIZABLE the first observation is recorded for validation at commit and
// a later read that observes a different value fails with
// ErrSerializationFailure, since that validation could no longer succeed.
func (t *InteractiveTxn) Read(ctx context.Context, key []byte) ([]byte, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	t.mu.Lock()
	if t.state != txnActive {
		t.mu.Unlock()
		return nil, false, ErrTxnClosed
	}
	if index := t.findLocked(key); index >= 0 {
		entry := t.ws.entries[index]
		switch entry.op {
		case WriteOpPut:
			value := bytes.Clone(t.ws.slice(entry.value))
			t.mu.Unlock()
			return value, true, nil
		case WriteOpDelete:
			t.mu.Unlock()
			return nil, false, nil
		}
	}
	reader := t.reader
	t.mu.Unlock()

	value, found, err := reader.ReadKey(ctx, key)
	if err != nil {
		return nil, false, err
	}
	if t.isolation != IsolationSerializable {
		return value, found, nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.state != txnActive {
		return nil, false, ErrTxnClosed
	}
	token := Observe(value, found)
	if index := t.findLocked(key); index >= 0 {
		entry := &t.ws.entries[index]
		if entry.op != WriteOpNone {
			// A concurrent statement of this session cannot exist; a write
			// landed only if the caller interleaved, so prefer the buffer.
			if entry.op == WriteOpPut {
				return bytes.Clone(t.ws.slice(entry.value)), true, nil
			}
			return nil, false, nil
		}
		if entry.validated {
			if entry.token != token {
				return nil, false, ErrSerializationFailure
			}
			return value, found, nil
		}
	}
	if err := t.roomLocked(len(key)); err != nil {
		return nil, false, err
	}
	index := t.entryLocked(key)
	entry := &t.ws.entries[index]
	entry.validated = true
	entry.token = token
	return value, found, nil
}

// Put buffers value for key. pre is the row the statement observed before
// writing; the first write of a key fixes its preimage, later writes keep it.
func (t *InteractiveTxn) Put(ctx context.Context, key, value []byte, pre Preimage) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return t.stage(key, WriteOpPut, value, pre)
}

// Delete buffers the deletion of key; pre is as for Put.
func (t *InteractiveTxn) Delete(ctx context.Context, key []byte, pre Preimage) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return t.stage(key, WriteOpDelete, nil, pre)
}

func (t *InteractiveTxn) stage(key []byte, op WriteOp, value []byte, pre Preimage) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.state != txnActive {
		return ErrTxnClosed
	}
	if len(key) == 0 {
		return ErrInvalidConfig
	}
	existing := t.findLocked(key)
	firstWrite := existing < 0 || t.ws.entries[existing].op == WriteOpNone
	add := len(value)
	if existing < 0 {
		add += len(key)
	}
	if firstWrite {
		add += len(pre.Value)
	}
	if err := t.roomLocked(add); err != nil {
		return err
	}
	if firstWrite && existing >= 0 {
		entry := t.ws.entries[existing]
		if entry.validated && entry.token != Observe(pre.Value, pre.Found) {
			return ErrSerializationFailure
		}
	}
	index := t.entryLocked(key)
	entry := &t.ws.entries[index]
	if firstWrite {
		entry.preFound = pre.Found
		entry.pre = arenaSpan{}
		if pre.Found {
			entry.pre = t.ws.appendBytes(pre.Value)
		}
	}
	entry.op = op
	entry.value = arenaSpan{}
	if op == WriteOpPut {
		entry.value = t.ws.appendBytes(value)
	}
	return nil
}

// Savepoint creates a named savepoint over the write buffer and the read
// tokens. Duplicate names shadow earlier savepoints per SQL semantics.
func (t *InteractiveTxn) Savepoint(name string) error {
	if name == "" {
		return ErrInvalidSavepoint
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.state != txnActive {
		return ErrTxnClosed
	}
	ws := t.workspaceLocked()
	ws.savepoints = append(ws.savepoints, savepointEntry{
		name: name, undoLen: len(ws.undo), entriesLen: len(ws.entries), arenaLen: len(ws.arena),
	})
	return nil
}

// RollbackTo restores the write buffer and preimages to the most recent
// savepoint named name. SERIALIZABLE read tokens taken after the savepoint are
// kept and still validated at COMMIT. That savepoint stays active; nested
// savepoints created after it are discarded.
func (t *InteractiveTxn) RollbackTo(name string) error {
	return t.rollbackTo(name, true)
}

// RollbackFailedStatement rolls back to savepoint name like RollbackTo but
// also discards the read tokens taken after it: it undoes a statement that
// failed, whose rows the client never received.
func (t *InteractiveTxn) RollbackFailedStatement(name string) error {
	return t.rollbackTo(name, false)
}

func (t *InteractiveTxn) rollbackTo(name string, keepReads bool) error {
	if name == "" {
		return ErrInvalidSavepoint
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.state != txnActive {
		return ErrTxnClosed
	}
	if t.ws == nil {
		return ErrSavepointNotFound
	}
	ws := t.ws
	at := -1
	for i := len(ws.savepoints) - 1; i >= 0; i-- {
		if ws.savepoints[i].name == name {
			at = i
			break
		}
	}
	if at < 0 {
		return ErrSavepointNotFound
	}
	sp := ws.savepoints[at]
	// A SERIALIZABLE read is not undone: the client already saw the row, so
	// its token stays validated at COMMIT. Collect the validated reads taken
	// after the savepoint before the write state is rolled back.
	var kept []keptRead
	for i := sp.undoLen; keepReads && i < len(ws.undo); i++ {
		index := ws.undo[i].index
		if index < sp.entriesLen && ws.entries[index].validated && !ws.undo[i].prev.validated {
			kept = append(kept, keptRead{index: index, token: ws.entries[index].token})
		}
	}
	for i := sp.entriesLen; keepReads && i < len(ws.entries); i++ {
		if entry := ws.entries[i]; entry.validated {
			kept = append(kept, keptRead{
				index: -1, key: bytes.Clone(ws.slice(entry.key)), token: entry.token,
			})
		}
	}
	for i := len(ws.undo) - 1; i >= sp.undoLen; i-- {
		undo := ws.undo[i]
		if undo.index < sp.entriesLen {
			ws.entries[undo.index] = undo.prev
			ws.markDirty(ws.slice(undo.prev.key))
		}
	}
	ws.undo = ws.undo[:sp.undoLen]
	for i := sp.entriesLen; i < len(ws.entries); i++ {
		key := ws.slice(ws.entries[i].key)
		ws.markDirty(key)
		delete(ws.index, string(key))
	}
	clear(ws.entries[sp.entriesLen:])
	ws.entries = ws.entries[:sp.entriesLen]
	ws.arena = ws.arena[:sp.arenaLen]
	clear(ws.savepoints[at+1:])
	ws.savepoints = ws.savepoints[:at+1]
	for _, read := range kept {
		index := read.index
		if index < 0 {
			// The entry was created after the savepoint, so its key went with
			// the truncated arena; re-create it as a read-only entry. A later
			// rollback to the same savepoint keeps it again the same way.
			index = t.entryLocked(read.key)
		} else {
			ws.undo = append(ws.undo, undoEntry{index: index, prev: ws.entries[index]})
		}
		ws.entries[index].validated = true
		ws.entries[index].token = read.token
	}
	return nil
}

// keptRead is a validated read that survives ROLLBACK TO SAVEPOINT: an entry
// that existed at the savepoint (index), or one created after it (key).
type keptRead struct {
	index int
	key   []byte
	token Observation
}

// ReleaseSavepoint destroys the most recent savepoint named name and any
// nested savepoints created after it without rolling back their changes.
func (t *InteractiveTxn) ReleaseSavepoint(name string) error {
	if name == "" {
		return ErrInvalidSavepoint
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.state != txnActive {
		return ErrTxnClosed
	}
	if t.ws == nil {
		return ErrSavepointNotFound
	}
	ws := t.ws
	for i := len(ws.savepoints) - 1; i >= 0; i-- {
		if ws.savepoints[i].name == name {
			clear(ws.savepoints[i:])
			ws.savepoints = ws.savepoints[:i]
			if len(ws.savepoints) == 0 {
				// Nothing can roll back past this point any more.
				ws.undo = ws.undo[:0]
			}
			return nil
		}
	}
	return ErrSavepointNotFound
}

// TakeDirty calls fn for every key whose net entry changed since the previous
// TakeDirty, with its current entry (present is false when the key no longer
// contributes to the commit), and then forgets them. entry aliases the
// workspace and is valid only during the call.
func (t *InteractiveTxn) TakeDirty(fn func(key []byte, entry CommitEntry, present bool) error) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.state != txnActive {
		return ErrTxnClosed
	}
	if t.ws == nil {
		return nil
	}
	ws := t.ws
	var first error
	for key := range ws.dirty {
		index, ok := ws.index[key]
		var commit CommitEntry
		present := false
		if ok {
			commit, present = ws.commitEntry(index)
		}
		if err := fn([]byte(key), commit, present); err != nil && first == nil {
			first = err
		}
	}
	clear(ws.dirty)
	return first
}

// commitEntry is entry index as a CommitEntry, or false when it contributes
// nothing to the commit (a read that is not validated).
func (ws *txnWorkspace) commitEntry(index int) (CommitEntry, bool) {
	entry := &ws.entries[index]
	if entry.op == WriteOpNone && !entry.validated {
		return CommitEntry{}, false
	}
	commit := CommitEntry{
		Key: ws.slice(entry.key), Op: entry.op,
		Validated: entry.validated && entry.op == WriteOpNone, Token: entry.token,
	}
	if entry.op != WriteOpNone {
		commit.Preimage = Preimage{Found: entry.preFound, Value: ws.slice(entry.pre)}
		if entry.op == WriteOpPut {
			commit.Value = ws.slice(entry.value)
		}
	}
	return commit, true
}

// Entries returns the transaction's net effect, one entry per key, in byte
// order of the key. The returned slices alias the workspace and are valid
// until Close.
func (t *InteractiveTxn) Entries() ([]CommitEntry, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.state != txnActive {
		return nil, ErrTxnClosed
	}
	if t.ws == nil || len(t.ws.entries) == 0 {
		return nil, nil
	}
	ws := t.ws
	out := make([]CommitEntry, 0, len(ws.entries))
	for i := range ws.entries {
		if commit, ok := ws.commitEntry(i); ok {
			out = append(out, commit)
		}
	}
	slices.SortFunc(out, func(a, b CommitEntry) int { return bytes.Compare(a.Key, b.Key) })
	return out, nil
}

// Close ends the transaction and releases its workspace. Closing an already
// closed transaction is a no-op.
func (t *InteractiveTxn) Close() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.state = txnClosed
	if t.ws != nil {
		t.ws.reset()
		txnWorkspacePool.Put(t.ws)
		t.ws = nil
	}
}
