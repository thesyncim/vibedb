package pgwire

import (
	"errors"
	"fmt"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/bytemap"
	"time"
)

func readSettingInTransaction(names string) *pgError {
	return newError(sqlstateActiveSQLTransaction,
		names+" cannot be changed inside a transaction block").
		withHint("set it before BEGIN; every statement inside a transaction block reads strong")
}

// setReadPolicy changes vibedb.read_policy outside a transaction block.
func (s *session) setReadPolicy(policy ReadPolicy) error {
	if err := s.applyReadPolicy(policy); err != nil {
		return err
	}
	s.readPolicy = policy
	s.setParameter(readPolicyParameter, readPolicyParam, readPolicyName(policy))
	return nil
}

// setReadStaleness changes vibedb.read_staleness outside a transaction block.
func (s *session) setReadStaleness(value string) error {
	staleness, _ := parseReadStaleness(value)
	if err := s.applyReadStaleness(staleness); err != nil {
		return err
	}
	s.readStaleness = staleness
	s.setParameter(readStalenessParameter, readStalenessParam, value)
	return nil
}

// resetReadSettings resets read policy and staleness to defaults (RESET ALL / DISCARD ALL).
func (s *session) resetReadSettings() error {
	if err := s.setReadPolicy(ReadPolicyStrong); err != nil {
		return err
	}
	return s.setReadStaleness(readStalenessParam.initial)
}

func (s *session) applyReadStaleness(staleness time.Duration) error {
	if staleness == s.appliedReadStaleness {
		return nil
	}
	setter, ok := s.sql.(BackendSessionReadPolicySetter)
	if !ok {
		return newError(sqlstateFeatureNotSupported, fmt.Sprintf(
			"%s = %v is not supported by this server's execution backend", readStalenessParameter,
			staleness)).
			withHint("this backend serves no stale reads; only the default " +
				readStalenessParam.initial + " is available here")
	}
	if err := setter.SetReadStaleness(staleness); err != nil {
		if pg, ok := err.(*pgError); ok {
			return pg
		}
		return newError(sqlstateInvalidParameterValue, fmt.Sprintf(
			"invalid value for parameter %q: %v: %v", readStalenessParameter, staleness, err)).withCause(err)
	}
	s.appliedReadStaleness = staleness
	return nil
}

func (s *session) applyReadPolicy(policy ReadPolicy) error {
	if policy == s.appliedReadPolicy {
		return nil
	}
	setter, ok := s.sql.(BackendSessionReadPolicySetter)
	if !ok {
		return newError(sqlstateFeatureNotSupported, fmt.Sprintf(
			"%s = %s is not supported by this server's execution backend", readPolicyParameter,
			readPolicyName(policy))).
			withHint("only " + readPolicyParameter + " = strong is available here")
	}
	if err := setter.SetReadPolicy(policy); err != nil {
		if pg, ok := err.(*pgError); ok {
			return pg
		}
		return newError(sqlstateFeatureNotSupported, fmt.Sprintf(
			"%s = %s was refused by the execution backend: %v", readPolicyParameter,
			readPolicyName(policy), err)).withCause(err)
	}
	s.appliedReadPolicy = policy
	return nil
}

// syncTransactionReadPolicy keeps the backend policy strong inside explicit tx blocks.
func (s *session) syncTransactionReadPolicy() {
	if s.readPolicy == ReadPolicyStrong && s.appliedReadPolicy == ReadPolicyStrong {
		return
	}
	want := s.readPolicy
	if s.sql.State() != sqldriver.SessionIdle {
		want = ReadPolicyStrong
	}
	if s.applyReadPolicy(want) != nil {
		_ = s.applyReadPolicy(ReadPolicyStrong)
		s.readPolicy = ReadPolicyStrong
		s.setParameter(readPolicyParameter, readPolicyParam, readPolicyName(ReadPolicyStrong))
	}
}

// txParamUndo is one journaled parameter change: the value before it and
// whether, and with what value, SET LOCAL had saved the parameter. Byte
// payloads live in session.txParamArena to avoid per-change string allocations.
type txParamUndo struct {
	name     string
	prevOff  uint32
	prevLen  uint32
	localOff uint32
	localLen uint32
	local    bool
}

func (s *session) saveTxParam(name string, inTx, local bool) {
	if !inTx {
		return
	}
	key := byteview.Bytes(name)
	var prevBytes []byte
	if s.params != nil {
		prevBytes, _ = s.params.Get(key)
	}
	// Append prev before localPrev so txParamUndo[mark].prevOff marks the exact
	// start of entry mark in txParamArena for O(1) savepoint truncation.
	prevOff := uint32(len(s.txParamArena))
	s.txParamArena = append(s.txParamArena, prevBytes...)
	prevLen := uint32(len(prevBytes))
	var localOff, localLen uint32
	var hadLocal bool
	if s.txLocalParams != nil {
		if raw, ok := s.txLocalParams.Get(key); ok {
			localOff = uint32(len(s.txParamArena))
			s.txParamArena = append(s.txParamArena, raw...)
			localLen = uint32(len(raw))
			hadLocal = true
		}
	}
	s.txParamUndo = append(s.txParamUndo, txParamUndo{
		name:     name,
		prevOff:  prevOff,
		prevLen:  prevLen,
		localOff: localOff,
		localLen: localLen,
		local:    hadLocal,
	})
	if s.txSavedParams == nil {
		s.txSavedParams = bytemap.NewBytesTable(4)
	}
	if !s.txSavedParams.Has(key) {
		s.txSavedParams.Put(key, prevBytes)
	}
	if local {
		if s.txLocalParams == nil {
			s.txLocalParams = bytemap.NewBytesTable(4)
		}
		if !s.txLocalParams.Has(key) {
			s.txLocalParams.Put(key, prevBytes)
		}
	} else if s.txLocalParams != nil {
		s.txLocalParams.Delete(key)
	}
}

func (s *session) restoreTxParams(rollback bool) {
	restore := s.txLocalParams
	if rollback {
		restore = s.txSavedParams
	}
	if restore != nil && restore.Len() > 0 {
		restore.Iterate(func(k, v []byte) bool {
			name := byteview.String(k)
			p, ok := parameterByName(name)
			if !ok {
				// A custom placeholder outlives the transaction that created
				// it, as in PostgreSQL: rolled back, it reads as empty.
				p = customParameter
			}
			s.setParameter(name, p, byteview.String(v))
			return true
		})
	}
	if s.txSavedParams != nil {
		s.txSavedParams.Reset()
	}
	if s.txLocalParams != nil {
		s.txLocalParams.Reset()
	}
	clear(s.txParamUndo)
	s.txParamUndo = s.txParamUndo[:0]
	s.txParamArena = s.txParamArena[:0]
}

// rollbackTxParams reverts changes journaled after mark (newest first).
func (s *session) rollbackTxParams(mark int) {
	for i := len(s.txParamUndo) - 1; i >= mark; i-- {
		undo := s.txParamUndo[i]
		p, ok := parameterByName(undo.name)
		if !ok {
			p = customParameter
		}
		prev := byteview.String(s.txParamArena[undo.prevOff : undo.prevOff+undo.prevLen])
		s.setParameter(undo.name, p, prev)
		key := byteview.Bytes(undo.name)
		if undo.local {
			if s.txLocalParams == nil {
				s.txLocalParams = bytemap.NewBytesTable(4)
			}
			s.txLocalParams.Put(key, s.txParamArena[undo.localOff:undo.localOff+undo.localLen])
		} else if s.txLocalParams != nil {
			s.txLocalParams.Delete(key)
		}
	}
	if mark < len(s.txParamUndo) {
		s.txParamArena = s.txParamArena[:s.txParamUndo[mark].prevOff]
		clear(s.txParamUndo[mark:])
		s.txParamUndo = s.txParamUndo[:mark]
	}
}

func (s *session) setParameter(name string, p *parameter, value string) {
	if current, ok := s.getParamView(name); ok && current == value {
		return
	}
	// The BytesTable copies key and value bytes into its owned arenas, so
	// SET text borrowing the current message buffer is safe without cloning.
	s.setParamRaw(name, value)
	s.updateCachedParam(name, value)
	if p.report {
		s.w.parameterStatus(name, value)
	}
}

// applySetTransaction applies SET TRANSACTION, SET [LOCAL] transaction_*, and
// SET SESSION CHARACTERISTICS AS TRANSACTION (variable.c semantics).
func (s *session) applySetTransaction(cmd *setTransaction) error {
	if cmd.session {
		for _, item := range [...]struct {
			on        bool
			name, val string
		}{
			{cmd.isolation, "default_transaction_isolation", isolationName(cmd.mode.isolation, cmd.mode.uncommitted)},
			{cmd.mode.deferrableSet, "default_transaction_deferrable", boolSetting(cmd.mode.deferrable)},
			{cmd.access, "default_transaction_read_only", boolSetting(cmd.mode.readOnly)},
		} {
			if item.on {
				if err := s.applySet(setCommand{name: item.name, value: item.val}); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if s.sql == nil || s.sql.State() != sqldriver.SessionInTransaction || s.implicitExtended {
		// PostgreSQL warns and changes nothing: the modes would apply to a
		// transaction that ends with this statement. The parameter spelling
		// is silent, except that SET LOCAL warns as it does for any
		// parameter.
		switch {
		case !cmd.parameter:
			s.w.noticeResponse("WARNING", sqlstateNoActiveTransaction,
				"SET TRANSACTION can only be used in transaction blocks")
		case cmd.local:
			s.w.noticeResponse("WARNING", sqlstateNoActiveTransaction,
				"SET LOCAL can only be used in transaction blocks")
		}
		return nil
	}
	subtransaction := len(s.txNotifySavepoints) > 0
	if cmd.isolation && (cmd.mode.uncommitted != s.transactionUncommitted || cmd.mode.isolation != s.transactionIsolation) {
		if s.transactionUsed {
			return newError(sqlstateActiveSQLTransaction,
				"SET TRANSACTION ISOLATION LEVEL must be called before any query")
		}
		if subtransaction {
			return newError(sqlstateActiveSQLTransaction,
				"SET TRANSACTION ISOLATION LEVEL must not be called in a subtransaction")
		}
	}
	if cmd.access && !cmd.mode.readOnly && s.transactionReadOnly {
		if subtransaction {
			return newError(sqlstateActiveSQLTransaction,
				"cannot set transaction read-write mode inside a read-only transaction")
		}
		if s.transactionUsed {
			return newError(sqlstateActiveSQLTransaction,
				"transaction read-write mode must be set before any query")
		}
	}
	if cmd.mode.deferrableSet {
		// PostgreSQL's check_transaction_deferrable refuses any change of
		// the mode, even to the value already in force, once the block has
		// a snapshot or inside a subtransaction.
		if subtransaction {
			return newError(sqlstateActiveSQLTransaction,
				"SET TRANSACTION [NOT] DEFERRABLE cannot be called within a subtransaction")
		}
		if s.transactionUsed {
			return newError(sqlstateActiveSQLTransaction,
				"SET TRANSACTION [NOT] DEFERRABLE must be called before any query")
		}
	}
	labels := [2]bool{s.transactionUncommitted, s.transactionDeferrable}
	if cmd.mode.deferrableSet {
		s.transactionDeferrable = cmd.mode.deferrable
	}
	if cmd.isolation {
		// READ UNCOMMITTED and READ COMMITTED run alike, so only the label
		// changes between them.
		s.transactionUncommitted = cmd.mode.uncommitted
	}
	previous := sqldriver.TxOptions{Isolation: s.transactionIsolation, ReadOnly: s.transactionReadOnly}
	next := previous
	if cmd.isolation {
		next.Isolation = cmd.mode.isolation
	}
	if cmd.access {
		next.ReadOnly = cmd.mode.readOnly
	}
	if next == previous {
		return nil
	}
	if s.transactionUsed || subtransaction {
		// The checks above leave only READ ONLY here: the block has run a
		// statement or holds a savepoint, so it must keep its work.
		return s.setTransactionReadOnly(true)
	}
	ctx := s.operationContext()
	if err := s.sql.Rollback(ctx); err != nil {
		s.transactionUncommitted, s.transactionDeferrable = labels[0], labels[1]
		return asPGError(err)
	}
	if err := s.sql.Begin(ctx, next); err != nil {
		s.transactionUncommitted, s.transactionDeferrable = labels[0], labels[1]
		if restoreErr := s.sql.Begin(ctx, previous); restoreErr != nil {
			return asPGError(errors.Join(err, restoreErr))
		}
		return asPGError(err)
	}
	s.transactionIsolation, s.transactionReadOnly = next.Isolation, next.ReadOnly
	return nil
}

// defaultTransactionMode is the mode a transaction gets from the session's
// default_transaction_isolation, _read_only and _deferrable.
func (s *session) defaultTransactionMode() transactionMode {
	isoRaw, _ := s.getParamView("default_transaction_isolation")
	level, uncommitted, _ := parseIsolationName(isoRaw)
	if level == sqldriver.IsolationDefault {
		level = sqldriver.IsolationReadCommitted
	}
	return transactionMode{
		isolation:     level,
		uncommitted:   uncommitted,
		readOnly:      s.boolParam("default_transaction_read_only"),
		deferrableSet: true,
		deferrable:    s.boolParam("default_transaction_deferrable"),
	}
}

// autocommits reports whether one statement on its own does what it would do in
// a transaction of this mode.
func (m transactionMode) autocommits() bool {
	return m.isolation == sqldriver.IsolationReadCommitted && !m.readOnly
}

// beginImplicitTransaction opens the implicit transaction around a Query
// message or an extended-protocol batch, with the session's default modes
// as PostgreSQL gives every transaction BEGIN does not describe.
func (s *session) beginImplicitTransaction() error {
	mode := s.defaultTransactionMode()
	if err := s.sql.Begin(s.operationContext(), sqldriver.TxOptions{Isolation: mode.isolation, ReadOnly: mode.readOnly}); err != nil {
		return err
	}
	s.transactionIsolation = mode.isolation
	s.transactionUncommitted = mode.uncommitted
	s.transactionReadOnly = mode.readOnly
	s.transactionDeferrable = mode.deferrable
	s.transactionUsed = false
	return nil
}

// setTransactionReadOnly changes the live transaction's access mode in place.
func (s *session) setTransactionReadOnly(readOnly bool) error {
	setter, ok := s.sql.(BackendSessionTransactionAccessSetter)
	if !ok {
		return newError(sqlstateFeatureNotSupported,
			"this backend cannot change a transaction's access mode after its first query")
	}
	if err := setter.SetTransactionReadOnly(readOnly); err != nil {
		return asPGError(err)
	}
	s.transactionReadOnly = readOnly
	return nil
}

// restoreTransactionReadOnly returns the access mode to the one in force when
// a released or rolled-back-to savepoint was created.
func (s *session) restoreTransactionReadOnly(readOnly bool) error {
	if readOnly == s.transactionReadOnly {
		return nil
	}
	return s.setTransactionReadOnly(readOnly)
}
