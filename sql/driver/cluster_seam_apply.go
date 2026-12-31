package driver

import (
	"bytes"
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"os"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/internal/txnclock"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
)

// Read-reuse and query constants mirrored for clusterdriver.
const (
	DriverQueryWorkers                 = driverQueryWorkers
	ReadReuseCatalogLayoutIdentitySize = readReuseCatalogLayoutIdentitySize
	ReadReuseParamTypeSize             = readReuseParamTypeSize
	ReadReusePreparedSize              = readReusePreparedSize
	ReplicatedReadReuseMaxParams       = replicatedReadReuseMaxParams
	ReplicatedReadReuseMaxPath         = replicatedReadReuseMaxPath
	ReplicatedReadReuseMaxSQL          = replicatedReadReuseMaxSQL
	ReplicatedReadReuseResultBytes     = replicatedReadReuseResultBytes
)

// TableHost exposes the narrow *table runtime surface needed by clusterdriver
// apply, read, and storage workflows without leaking unexported *table methods.
type TableHost interface {
	Durable() *durable.Table
	File() *os.File
	Meta() *tableMeta
	Schema() *store.Schema
	ColumnarCols() []columnbatch.ColSpec
	Primary() vibejson.CompiledPointer
	SetFile(f *os.File)
	SetCollection(c *durable.Table)
	SetSchema(s *store.Schema)
	SetMeta(m *tableMeta)
	MetaOps() TableMetaOps
	DurableOptions() durable.Options
	InitColumnarLayout() error
	IsColumnar() bool
	MutationLimits() (durable.Options, error)
	RecordWriteIfNoActive() bool
	RecordBinary(keys txnclock.BinaryKeys)
	ConflictsObserve() uint64
}

// AsTableHost wraps t in a TableHost adapter. Returns nil when t is nil.
func AsTableHost(t *table) TableHost {
	if t == nil {
		return nil
	}
	return tableHost{t: t}
}

type tableHost struct {
	t *table
}

func (h tableHost) Durable() *durable.Table             { return h.t.collection }
func (h tableHost) File() *os.File                      { return h.t.file }
func (h tableHost) Meta() *tableMeta                    { return h.t.meta }
func (h tableHost) Schema() *store.Schema               { return h.t.schema }
func (h tableHost) ColumnarCols() []columnbatch.ColSpec { return h.t.columnarCols }
func (h tableHost) Primary() vibejson.CompiledPointer   { return h.t.primary }
func (h tableHost) SetFile(f *os.File) {
	if h.t != nil {
		h.t.file = f
	}
}
func (h tableHost) SetCollection(c *durable.Table) {
	if h.t != nil {
		h.t.collection = c
	}
}
func (h tableHost) SetSchema(s *store.Schema) {
	if h.t != nil {
		h.t.schema = s
	}
}
func (h tableHost) SetMeta(m *tableMeta) {
	if h.t != nil {
		h.t.meta = m
	}
}
func (h tableHost) MetaOps() TableMetaOps           { return AsTableMetaOps(h.t.meta) }
func (h tableHost) DurableOptions() durable.Options { return h.t.durableOptions() }
func (h tableHost) InitColumnarLayout() error       { return h.t.initColumnarLayout() }
func (h tableHost) IsColumnar() bool                { return h.t.isColumnar() }
func (h tableHost) MutationLimits() (durable.Options, error) {
	return h.t.mutationLimits()
}
func (h tableHost) RecordWriteIfNoActive() bool {
	return h.t.conflicts.recordWriteIfNoActive()
}
func (h tableHost) RecordBinary(keys txnclock.BinaryKeys) {
	h.t.conflicts.recordBinary(keys)
}
func (h tableHost) ConflictsObserve() uint64 {
	return h.t.conflicts.observe()
}

// StmtHost exposes the narrow prepared statement execution and read-reuse
// boundary needed by clusterdriver without leaking unexported *stmt methods.
type StmtHost interface {
	Exec(ctx context.Context, args []any) (sqldriver.Result, error)
	ReplicatedReadReuseEligible() bool
	Query() *query.Statement
	Closed() bool
}

// AsStmtHost wraps s in a StmtHost adapter. Returns nil when s is nil.
func AsStmtHost(s *stmt) StmtHost {
	if s == nil {
		return nil
	}
	return stmtHost{s: s}
}

type stmtHost struct {
	s *stmt
}

func (h stmtHost) Exec(ctx context.Context, args []any) (sqldriver.Result, error) {
	return h.s.exec(ctx, args)
}
func (h stmtHost) ReplicatedReadReuseEligible() bool { return h.s.replicatedReadReuseEligible() }
func (h stmtHost) Query() *query.Statement           { return h.s.query }
func (h stmtHost) Closed() bool                      { return h.s.closed }

// ConnApplyOps wraps conn-level clock and read-reuse helpers needed by
// clusterdriver apply and point-read workflows.
func AdoptConnClock(c *conn, clock query.Clock) {
	if c != nil {
		c.adoptClock(clock)
	}
}

// ConnReadReuseArgsBytes returns the retained argument byte count for c.
func ConnReadReuseArgsBytes(c *conn) int64 {
	if c == nil {
		return 0
	}
	return c.readReuseArgsBytes()
}

// TxApplyResolvedMutations applies staged mutations to state on t.
func TxApplyResolvedMutations(t *tx, state *txTable, staged []stagedTxMutation) error {
	return t.applyResolvedMutations(state, staged)
}

// TxTrackSerializablePointRead records a serializable point read on t.
func TxTrackSerializablePointRead(t *tx, state *txTable, key string) {
	t.trackSerializablePointRead(state, key)
}

// Exported apply, read-reuse, locking, and mutation helper wrappers.
func AddRetainedBytes(total *int64, value int64) bool {
	return addRetainedBytes(total, value)
}
func AddRetainedCapacityBytes(total *int64, count int, element uintptr) bool {
	return addRetainedCapacityBytes(total, count, element)
}
func ReplicatedReadReuseParamTypesBound(types []ParamType) bool {
	return replicatedReadReuseParamTypesBound(types)
}
func ReplicatedReadReuseTextBound(text string) bool {
	return replicatedReadReuseTextBound(text)
}
func CanonicalMutationCapturePostimage(doc []byte, maxDocBytes int) ([]byte, error) {
	return canonicalMutationCapturePostimage(doc, maxDocBytes)
}
func RlockContext(ctx context.Context, mu *databaseLock) error {
	return rlockContext(ctx, mu)
}
func NewTransactionTableState(name string, layout transactionTableLayout, allocatePending bool) (*txTable, error) {
	return newTransactionTableState(name, layout, allocatePending)
}
func HasColumnarKeyInSnapshot(snap *durable.Snapshot, key []byte) (bool, error) {
	return hasColumnarKeyInSnapshot(snap, key)
}

// ReadCutTable wraps a *txTable inside a ReadSessionHandle without exposing
// *txTable internals across the package boundary.
type ReadCutTable struct {
	t *txTable
}

func (rt *ReadCutTable) IsColumnar() bool {
	return rt != nil && rt.t != nil && rt.t.incarnation.isColumnar()
}

func (rt *ReadCutTable) InsertUndoMutation(key, before []byte, remove, existed bool) {
	if rt == nil || rt.t == nil {
		return
	}
	rt.t.writes.insertBytes(key, txMutation{Bytes: before, Remove: remove, Existed: existed})
}

// ReadSessionHandle owns one single-consumer read-only Session, conn, and
// repeatable-read tx backed by borrowed snapshots or a point result.
type ReadSessionHandle struct {
	session  Session
	conn     conn
	pointPtr any
}

// NewReadCutSession allocates or reuses a read-only Session pinned to db's
// current layout epoch and options. Passing reuse preserves prepared statements.
func NewReadCutSession(
	db DriverHost, options query.ExecOptions, relationCount int, reuse *ReadSessionHandle,
) (*ReadSessionHandle, error) {
	dh, ok := unwrapDatabaseHost(db)
	if !ok {
		return nil, ErrDatabaseClosed
	}
	h := reuse
	var prepared []*Prepared
	if h == nil {
		h = &ReadSessionHandle{}
	} else {
		if h.session.current != nil || h.conn.open {
			return nil, ErrCursorOpen
		}
		if h.conn.tx != nil {
			return nil, errors.New("vibedb: reusable replicated read has an active transaction")
		}
		prepared = h.session.prepared
	}
	if options.Workers == 0 {
		options.Workers = driverQueryWorkers
	}
	epoch := dh.d.layoutEpoch.Load()
	if epoch == nil {
		return nil, errors.New("vibedb: live catalog layout is unavailable")
	}
	h.conn.db = dh.d
	h.conn.setDirectWritesFenced(true)
	h.conn.exec.Options = options
	h.conn.adoptClock(options.Clock)
	t := &tx{
		conn:              &h.conn,
		readOnly:          true,
		isolation:         IsolationRepeatableRead,
		borrowedSnapshots: true,
		layoutEpoch:       epoch,
		views:             epoch.views,
		tables:            newNameTable[*txTable](relationCount),
	}
	h.conn.tx = t
	h.session = Session{conn: &h.conn, state: SessionInTransaction, prepared: prepared}
	return h, nil
}

func (h *ReadSessionHandle) Session() *Session {
	if h == nil {
		return nil
	}
	return &h.session
}

func (h *ReadSessionHandle) Conn() ConnHost {
	if h == nil {
		return nil
	}
	return h.conn.connHost()
}

func (h *ReadSessionHandle) DB() DriverHost {
	if h == nil || h.conn.db == nil {
		return nil
	}
	return h.conn.db.driverHost()
}

func (h *ReadSessionHandle) PointExecution() any {
	if h == nil {
		return nil
	}
	return h.pointPtr
}

func (h *ReadSessionHandle) SetPointExecution(p any, options query.ExecOptions) error {
	if h == nil {
		return ErrSessionClosed
	}
	if h.session.current != nil || h.conn.open || h.conn.tx != nil {
		return ErrCursorOpen
	}
	if options.Workers == 0 {
		options.Workers = driverQueryWorkers
	}
	h.pointPtr = p
	h.conn.setPointExecution(p)
	h.conn.exec.Options = options
	h.conn.adoptClock(options.Clock)
	h.session.state = SessionIdle
	return nil
}

func (h *ReadSessionHandle) AttachTable(
	name string, snapshot *durable.Snapshot, cut driverReadCut, relation uint16, allocatePending bool,
) (*ReadCutTable, error) {
	if h == nil || h.conn.tx == nil || h.conn.tx.layoutEpoch == nil {
		return nil, ErrSessionClosed
	}
	layout, exists := h.conn.tx.layoutEpoch.tableLayout(name)
	if !exists || snapshot == nil {
		return nil, ErrTableNotFound
	}
	state, err := newTransactionTableState(name, layout, allocatePending)
	if err != nil {
		return nil, err
	}
	state.snapshot, state.readCut, state.readRelation = snapshot, cut, relation
	state.filterSource = query.NewFileFilterSource(state)
	h.conn.tx.tables.set(name, state)
	return &ReadCutTable{t: state}, nil
}

func (h *ReadSessionHandle) AttachPointTable(
	name string, key []byte, found bool, raw []byte,
) error {
	if h == nil || h.conn.tx == nil || h.conn.tx.layoutEpoch == nil {
		return ErrSessionClosed
	}
	layout, exists := h.conn.tx.layoutEpoch.tableLayout(name)
	if !exists {
		return ErrTableNotFound
	}
	state, err := newTransactionTableState(name, layout, false)
	if err != nil {
		return err
	}
	state.pointBacked = true
	state.pointKey = string(key)
	state.pointFound = found
	if found {
		state.pointDocument = append([]byte(nil), raw...)
	}
	state.filterSource = query.NewFileFilterSource(state)
	h.conn.tx.tables.set(name, state)
	return nil
}

func (h *ReadSessionHandle) TableSnapshot(name string) *durable.Snapshot {
	if h == nil || h.conn.tx == nil {
		return nil
	}
	state := h.conn.tx.tables.get(name)
	if state == nil {
		return nil
	}
	return state.snapshot
}

func (h *ReadSessionHandle) HasActiveTx() bool {
	return h != nil && h.conn.tx != nil
}

func (h *ReadSessionHandle) HasCursor() bool {
	return h != nil && (h.session.current != nil || h.conn.open)
}

func (h *ReadSessionHandle) CloseCurrentCursor() error {
	var err error
	if h != nil && h.session.current != nil {
		err = h.session.current.Close()
	}
	if h != nil && h.conn.open {
		err = errors.Join(err, ErrCursorOpen)
	}
	return err
}

func (h *ReadSessionHandle) PrepareRetained(
	ctx context.Context, text string, parameterTypes []ParamType,
) (*Prepared, error) {
	if h == nil {
		return nil, ErrSessionClosed
	}
	h.conn.retainReadPreparation = true
	defer func() { h.conn.retainReadPreparation = false }()
	if len(parameterTypes) == 0 {
		return h.session.Prepare(ctx, text)
	}
	return h.session.PrepareWithParameterTypes(ctx, text, parameterTypes)
}

func (h *ReadSessionHandle) CheckReuseSlotPrepared(p *Prepared) bool {
	return h != nil && len(h.session.prepared) == 1 && h.session.hasPrepared(p)
}

func (h *ReadSessionHandle) ExecReadReuseCapacityBytes() int64 {
	if h == nil {
		return 0
	}
	var total int64
	if !addRetainedBytes(&total, h.conn.exec.ReadReuseCapacityBytes()) ||
		!addRetainedBytes(&total, h.conn.readReuseArgsBytes()) {
		return -1
	}
	return total
}

func (h *ReadSessionHandle) ResetForReadReuse() error {
	if h == nil || h.conn.db == nil {
		return ErrSessionClosed
	}
	if h.session.current != nil || h.conn.open {
		return ErrCursorOpen
	}
	if h.conn.tx != nil {
		if err := h.conn.tx.Rollback(); err != nil {
			return err
		}
		h.conn.tx = nil
	}
	h.session.state = SessionIdle
	return h.conn.resetForReadReuse()
}

func (h *ReadSessionHandle) CloseReuseSlot() {
	if h == nil {
		return
	}
	_ = h.conn.rowset.Close()
	_ = h.session.Close()
}

func (h *ReadSessionHandle) LayoutToken() *LayoutToken {
	if h == nil || h.conn.tx == nil {
		return nil
	}
	return h.conn.tx.layoutEpoch.identityToken()
}

func (h *ReadSessionHandle) ExecStats() query.ExecStats {
	if h == nil {
		return query.ExecStats{}
	}
	return h.conn.exec.Stats
}

func (h *ReadSessionHandle) ExecResult() *query.Result {
	if h == nil {
		return nil
	}
	return &h.conn.exec.Result
}

func (s *Session) ConnHost() ConnHost {
	if s == nil || s.conn == nil {
		return nil
	}
	return s.conn.connHost()
}

func (s *Session) TxHasTable(name string) bool {
	return s != nil && s.conn != nil && s.conn.tx != nil && s.conn.tx.tables.get(name) != nil
}

func (s *Session) TxTableCount() int {
	if s == nil || s.conn == nil || s.conn.tx == nil {
		return 0
	}
	return s.conn.tx.tables.len()
}

func TxTableHasActiveReadCut(state *TxTableCore) bool {
	return state != nil && state.readCut != nil
}

func (s *Session) TxTableReadCut(name string) any {
	if s == nil || s.conn == nil || s.conn.tx == nil {
		return nil
	}
	st := s.conn.tx.tables.get(name)
	if st == nil {
		return nil
	}
	return st.readCut
}

func (s *Session) SetTxTableReadCut(name string, cut driverReadCut) {
	if s == nil || s.conn == nil || s.conn.tx == nil {
		return
	}
	if st := s.conn.tx.tables.get(name); st != nil {
		st.readCut = cut
	}
}

func (s *Session) TxTableAppendRaw(name string, dst []byte, key string) ([]byte, bool, error) {
	if s == nil || s.conn == nil || s.conn.tx == nil {
		return dst, false, ErrNoTransaction
	}
	st := s.conn.tx.tables.get(name)
	if st == nil {
		return dst, false, ErrTableNotFound
	}
	return st.appendRaw(dst, key)
}

func (h *ReadSessionHandle) Close() error {
	if h == nil {
		return nil
	}
	return h.session.Close()
}

// Prepared read-reuse and validation helpers.
func PreparedStmtHost(p *Prepared) StmtHost {
	if p == nil {
		return nil
	}
	return AsStmtHost(p.statement)
}

func PreparedLayoutToken(p *Prepared, db DriverHost) (*LayoutToken, string, bool) {
	dh, ok := unwrapDatabaseHost(db)
	if !ok || p == nil || p.statement == nil || p.statement.query == nil ||
		p.session == nil || p.session.conn == nil || p.session.conn.db != dh.d {
		return nil, "", false
	}
	tok := dh.d.layoutEpoch.Load().identityToken()
	if p.session.conn.tx != nil {
		tok = p.session.conn.tx.layoutEpoch.identityToken()
	}
	return tok, p.statement.query.Table(), true
}

func PreparedPrimaryKeyPathsMatch(p *Prepared, paths []string) bool {
	if p == nil || p.statement == nil || len(paths) == 0 {
		return false
	}
	return p.statement.preparedReadPrimaryKeyPathsMatch(paths)
}

func PreparedPrimaryKeyPathsMatchBytes(p *Prepared, paths [][]byte) bool {
	if p == nil || p.statement == nil || len(paths) == 0 {
		return false
	}
	var buf [8]string
	strs := buf[:0]
	for _, b := range paths {
		strs = append(strs, string(b))
	}
	return p.statement.preparedReadPrimaryKeyPathsMatch(strs)
}

func ResetPreparedForReuse(p *Prepared) error {
	if p == nil || p.statement == nil {
		return ErrReplicatedReadReuseUnsupported
	}
	return p.statement.resetReadForReuse()
}

func PreparedReuseRetainedBytes(p *Prepared) (int64, bool) {
	if p == nil || p.statement == nil {
		return 0, false
	}
	return p.statement.readReuseRetainedBytes()
}

// DriverHost helpers for replicated read sessions and graph probes.
func DriverLayoutTokenPtr(db DriverHost) *LayoutToken {
	dh, ok := unwrapDatabaseHost(db)
	if !ok {
		return nil
	}
	return dh.d.layoutEpoch.Load().identityToken()
}

func DriverRLockContext(ctx context.Context, db DriverHost) error {
	dh, ok := unwrapDatabaseHost(db)
	if !ok {
		return ErrDatabaseClosed
	}
	return rlockContext(ctx, &dh.d.mu)
}

func DriverTableLayoutMatches(db DriverHost, name string, tbl TableHost, primaryKeys []string) (int, bool) {
	dh, ok := unwrapDatabaseHost(db)
	if !ok {
		return 0, false
	}
	th, ok := tbl.(tableHost)
	if !ok || th.t == nil {
		return 0, false
	}
	epoch := dh.d.layoutEpoch.Load()
	if epoch == nil {
		return 0, false
	}
	layout, ok := epoch.tableLayout(name)
	if !ok || layout.incarnation != th.t || layout.schema != th.t.schema {
		return 0, false
	}
	if len(primaryKeys) == 1 {
		if layout.primaryKey == primaryKeys[0] && len(layout.primaryKeys) == 0 {
			return layout.limits.MaxKeyBytes, true
		}
		return 0, false
	}
	if len(layout.primaryKeys) != len(primaryKeys) {
		return 0, false
	}
	for i := range primaryKeys {
		if layout.primaryKeys[i] != primaryKeys[i] {
			return 0, false
		}
	}
	return layout.limits.MaxKeyBytes, true
}

func DriverCachedReplicatedStore(db DriverHost) *ReplicatedShardStoreIdentity {
	dh, ok := unwrapDatabaseHost(db)
	if !ok {
		return nil
	}
	return dh.d.cachedReplicatedShardStore()
}

func TableMetaGraphInteger(meta TableMetaOps, path string) bool {
	tm, ok := meta.(tableMetaOps)
	return ok && tm.m != nil && tm.m.graphInteger(path)
}

func TableHostPrimaryPointers(tbl TableHost) (string, []string) {
	th, ok := tbl.(tableHost)
	if !ok || th.t == nil {
		return "", nil
	}
	return th.t.meta.PrimaryKey, th.t.meta.primaryKeyPointers()
}

// GraphPredicateFilter wraps unexported graphPredicate for clusterdriver.
type GraphPredicateFilter struct {
	p graphPredicate
}

func (f *GraphPredicateFilter) Prepare(key string) error { return f.p.prepare(key) }
func (f *GraphPredicateFilter) Match(doc []byte, budget int64) (bool, error) {
	return f.p.match(doc, budget)
}

// DistributedTargetCommit exports distributedTargetCommit for clusterdriver.
type DistributedTargetCommit = distributedTargetCommit

// NewDistributedTargetCommit constructs a DistributedTargetCommit with owned document slice.
func NewDistributedTargetCommit(
	id [16]byte, revision uint64, rowsAffected int64, doc []byte,
) *DistributedTargetCommit {
	c := &distributedTargetCommit{
		id:           id,
		revision:     revision,
		rowsAffected: rowsAffected,
	}
	if len(doc) <= len(c.documentBuf) {
		n := copy(c.documentBuf[:], doc)
		c.document = c.documentBuf[:n]
	} else {
		c.document = bytes.Clone(doc)
	}
	return c
}

// RunDistributedTargetCommit validates session/transaction readiness, pins the
// distributed target commit record onto the active tx, commits, and updates
// session state.
func RunDistributedTargetCommit(
	s *Session,
	ctx context.Context,
	build func() (*DistributedTargetCommit, int64, error),
	errAlreadyApplied error,
) (int64, error) {
	if err := s.live(); err != nil {
		return 0, err
	}
	if s.current != nil {
		return 0, ErrCursorOpen
	}
	if s.state != SessionInTransaction || s.conn.tx == nil {
		return 0, ErrNoTransaction
	}
	commit, rowsAffected, err := build()
	if err != nil {
		return 0, err
	}
	if err := contextCheckpoint(ctx); err != nil {
		s.state = SessionFailedTransaction
		return 0, err
	}
	t := s.conn.tx
	t.distributedTarget = commit
	err = t.Commit()
	s.state = SessionIdle
	if errAlreadyApplied != nil && errors.Is(err, errAlreadyApplied) {
		return commit.rowsAffected, nil
	}
	if err != nil {
		return 0, err
	}
	return rowsAffected, nil
}

// GlobalIndexMutationEntry describes one staged mutation for a global-index relation.
type GlobalIndexMutationEntry struct {
	Key      string
	Document []byte
	Remove   bool
	Existed  bool
}

// GlobalIndexMutationHandle encapsulates *Session + *tx + *txTable for
// ApplyGlobalIndexMutation without exposing internal transaction types.
type GlobalIndexMutationHandle struct {
	s           *Session
	tx          *tx
	state       *txTable
	maxKeyBytes int
}

func BeginGlobalIndexMutation(
	s *Session, ctx context.Context, relation string, errInvalid error,
) (*GlobalIndexMutationHandle, error) {
	if err := s.ready(ctx); err != nil {
		return nil, err
	}
	if s.state != SessionInTransaction || s.conn.tx == nil {
		return nil, ErrNoTransaction
	}
	if s.conn.tx.refusesWrites() {
		return nil, s.fail(ErrReadOnlyTransaction)
	}
	state := s.conn.tx.tables.get(relation)
	if state == nil {
		return nil, s.fail(fmt.Errorf("%w: %q", ErrTableNotFound, relation))
	}
	if state.schema != nil || len(state.incarnation.meta.Indexes) != 0 {
		return nil, s.fail(fmt.Errorf("%w: relation %q must be schemaless and locally unindexed", errInvalid, relation))
	}
	return &GlobalIndexMutationHandle{
		s: s, tx: s.conn.tx, state: state, maxKeyBytes: state.limits.MaxKeyBytes,
	}, nil
}

func (h *GlobalIndexMutationHandle) MaxKeyBytes() int { return h.maxKeyBytes }
func (h *GlobalIndexMutationHandle) TrackRead(key string) {
	h.tx.trackSerializablePointRead(h.state, key)
}
func (h *GlobalIndexMutationHandle) PointRaw() []byte     { return h.s.conn.pointRaw }
func (h *GlobalIndexMutationHandle) SetPointRaw(b []byte) { h.s.conn.pointRaw = b }
func (h *GlobalIndexMutationHandle) Fail(err error) error { return h.s.fail(err) }
func (h *GlobalIndexMutationHandle) AppendRaw(dst []byte, key string) ([]byte, bool, error) {
	return h.state.appendRaw(dst, key)
}
func (h *GlobalIndexMutationHandle) AdmitStaged(relation string, entries []GlobalIndexMutationEntry) error {
	distinct := max(h.state.highWaterKeys, h.state.writes.count())
	stagedBytes := max(h.state.highWaterBytes, h.state.stagedBytes)
	probeBytes := h.state.stagedBytes
	for i := range entries {
		e := &entries[i]
		if prev, present := h.state.writes.get(e.Key); present {
			probeBytes -= len(e.Key) + len(prev.Document())
		} else {
			distinct++
		}
		probeBytes += len(e.Key) + len(e.Document)
		stagedBytes = max(stagedBytes, probeBytes)
	}
	if distinct > h.state.limits.MaxBatchDocuments {
		return fmt.Errorf("%w: global index relation %q would stage %d keys, limit %d: %w",
			ErrTransactionTooLarge, relation, distinct, h.state.limits.MaxBatchDocuments, durable.ErrBatchTooLarge)
	}
	if stagedBytes > h.state.limits.MaxBatchBytes {
		return fmt.Errorf("%w: global index relation %q would stage %d bytes, limit %d: %w",
			ErrTransactionTooLarge, relation, stagedBytes, h.state.limits.MaxBatchBytes, durable.ErrBatchTooLarge)
	}
	return nil
}
func (h *GlobalIndexMutationHandle) ApplyResolved(entries []GlobalIndexMutationEntry) error {
	var buf [2]stagedTxMutation
	out := buf[:0]
	for _, e := range entries {
		out = append(out, stagedTxMutation{key: e.Key, document: e.Document, remove: e.Remove, existed: e.Existed})
	}
	return h.tx.applyResolvedMutations(h.state, out)
}

// RunIdleSessionOp checks session readiness & idle state and passes the
// underlying DriverHost and reusable pointRaw scratch buffer to fn.
func RunIdleSessionOp(s *Session, ctx context.Context, fn func(db DriverHost, pointRaw *[]byte) error) error {
	if err := s.ready(ctx); err != nil {
		return err
	}
	if s.state != SessionIdle {
		return ErrTransactionActive
	}
	return fn(s.conn.db.driverHost(), &s.conn.pointRaw)
}

// PointRows exports sql/driver's unexported rows type so ClusterSeam point
// execution providers can name the return type of QueryPointExecution.
type PointRows = rows

// QueryPointExecution runs a bound point-execution query on s using raw point
// bytes, keeping pointMaterializationBudget, pointSource, pointDocs, and rows
// encapsulated inside sql/driver.
func QueryPointExecution(
	sh StmtHost, ctx context.Context, args []any,
	pTable string, pKey, pRaw []byte, found bool,
	candidates [][]byte,
) (*rows, error) {
	st, ok := sh.(stmtHost)
	if !ok || st.s == nil || st.s.conn == nil {
		return nil, ErrReplicatedReadReuseUnsupported
	}
	s := st.s
	if !s.replicatedReadReuseEligible() || s.query.Table() != pTable {
		return nil, ErrReplicatedReadReuseUnsupported
	}
	source := query.FromSnapshot(store.Snapshot{})
	if found {
		if len(candidates) <= 1 {
			if candidates != nil {
				if len(candidates) == 0 || !bytes.Equal(candidates[0], pKey) {
					found = false
				} else {
					limit, err := driverQueryMemory(s.conn.exec.Options)
					if err != nil {
						return nil, err
					}
					budget := pointMaterializationBudget{limit: limit}
					if err := budget.addBytes(len(pKey), pRaw); err != nil {
						return nil, err
					}
				}
			}
			if found {
				s.conn.pointSource.Bind(pRaw)
				defer s.conn.pointSource.Bind(nil)
				source = query.FromValidatedRaw(&s.conn.pointSource)
			}
		} else {
			s.conn.pointDocs.Reset()
			limit, err := driverQueryMemory(s.conn.exec.Options)
			if err != nil {
				return nil, err
			}
			budget := pointMaterializationBudget{limit: limit}
			emitted := false
			for _, key := range candidates {
				if err := contextCheckpoint(ctx); err != nil {
					return nil, err
				}
				if !bytes.Equal(key, pKey) || emitted {
					continue
				}
				emitted = true
				if err := budget.addBytes(len(key), pRaw); err != nil {
					return nil, err
				}
				if _, err := s.conn.pointDocs.Append(pRaw); err != nil {
					return nil, err
				}
			}
			source = query.FromSegment(&s.conn.pointDocs)
		}
	}
	cursor, err := s.query.RunInto(&s.conn.exec, source, args)
	if err != nil {
		return nil, err
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	s.conn.open = true
	return s.conn.resetRows(s, cursor, nil), nil
}

var (
	_ TableHost = tableHost{}
	_ StmtHost  = stmtHost{}
)
