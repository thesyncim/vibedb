package pgwire

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/pageio"
	"github.com/thesyncim/vibedb/internal/settings"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson/x/byteview"
)

func isASCIISpace(b byte) bool {
	return b == ' ' || b == '\t' || b == '\n' || b == '\v' || b == '\f' || b == '\r'
}

func trimSpaceExact(s string) string {
	start := 0
	for start < len(s) && isASCIISpace(s[start]) {
		start++
	}
	end := len(s)
	for end > start && isASCIISpace(s[end-1]) {
		end--
	}
	if start < end && (s[start] >= 0x80 || s[end-1] >= 0x80) {
		return strings.TrimSpace(s[start:end])
	}
	return s[start:end]
}

// trimGUCQuoted matches strings.TrimSpace(strings.Trim(raw, "'\"")) without
// allocating.
func trimGUCQuoted(raw string) string {
	start := 0
	for start < len(raw) && (raw[start] == '\'' || raw[start] == '"') {
		start++
	}
	end := len(raw)
	for end > start && (raw[end-1] == '\'' || raw[end-1] == '"') {
		end--
	}
	return trimSpaceExact(raw[start:end])
}

func (s *session) getParam(name string) string {
	if s.params == nil {
		return ""
	}
	v, ok := s.params.Get(byteview.Bytes(name))
	if !ok || len(v) == 0 {
		return ""
	}
	return string(v)
}

// getParamView aliases the session's BytesTable value arena. Callers must not
// retain the returned string across any mutation of s.params.
func (s *session) getParamView(name string) (string, bool) {
	if s.params == nil {
		return "", false
	}
	v, ok := s.params.Get(byteview.Bytes(name))
	if !ok {
		return "", false
	}
	return byteview.String(v), true
}

func (s *session) setParamRaw(name, value string) {
	if s.params == nil {
		s.params = bytemap.NewBytesTable(len(parameters))
	}
	s.params.Put(byteview.Bytes(name), byteview.Bytes(value))
}

func (s *session) deleteParamRaw(name string) {
	if s.params != nil {
		s.params.Delete(byteview.Bytes(name))
	}
}

func (s *session) hasParam(name string) bool {
	return s.params != nil && s.params.Has(byteview.Bytes(name))
}

func (s *session) updateCachedParam(name, value string) {
	if name == "application_name" {
		if s.appName != value {
			s.appName = strings.Clone(value)
		}
		return
	}
	if s.applyLimitParam(name, value) {
		return
	}
	if name == "work_mem" {
		s.applyWorkMem(value)
		return
	}
	if name == typedResultsParameter {
		next := parseBoolGUC(value)
		if next != s.typedResults {
			s.typedResults = next
			s.clearSimpleCache()
		}
		return
	}
	if name == copyChunkRowsParameter {
		n, _ := strconv.Atoi(trimGUCQuoted(value))
		if n < 0 {
			n = 0
		}
		s.copyChunkRows = n
		return
	}
	var target *time.Duration
	isLockTimeout := false
	switch name {
	case "statement_timeout":
		target = &s.statementTimeout
	case "lock_timeout":
		target = &s.lockTimeout
		isLockTimeout = true
	case "idle_session_timeout":
		target = &s.idleSessionTimeout
	case "idle_in_transaction_session_timeout":
		target = &s.idleInTxTimeout
	case "transaction_timeout":
		target = &s.transactionTimeout
	default:
		return
	}
	*target = 0
	if value != "" && value != "0" {
		if ms, err := parsePGDurationMillis(value); err == nil && ms > 0 {
			*target = time.Duration(ms) * time.Millisecond
		}
	}
	if isLockTimeout && s.sql != nil {
		if setter, ok := s.sql.(BackendSessionLockTimeoutSetter); ok {
			_ = setter.SetLockTimeout(s.lockTimeout)
		}
	}
}

func (s *session) applyWorkMem(value string) {
	if s == nil || s.sql == nil {
		return
	}
	limit, ok := parsePGMemoryBytes(value)
	if !ok || limit <= 0 {
		return
	}
	if s.server != nil && s.server.opts.MaxIntermediateBytes > 0 && limit > s.server.opts.MaxIntermediateBytes {
		limit = s.server.opts.MaxIntermediateBytes
	}
	_ = s.sql.SetIntermediateLimit(limit)
}

func parsePGMemoryBytes(raw string) (int64, bool) {
	v := trimGUCQuoted(raw)
	if v == "" {
		return 0, false
	}
	split := 0
	for split < len(v) && v[split] >= '0' && v[split] <= '9' {
		split++
	}
	if split == 0 {
		return 0, false
	}
	n, err := strconv.ParseInt(v[:split], 10, 64)
	if err != nil || n <= 0 {
		return 0, false
	}
	unit := trimSpaceExact(v[split:])
	var mult int64
	switch len(unit) {
	case 0:
		mult = 1024
	case 1:
		if unit[0]|0x20 != 'b' {
			return 0, false
		}
		mult = 1
	case 2:
		if unit[1]|0x20 != 'b' {
			return 0, false
		}
		switch unit[0] | 0x20 {
		case 'k':
			mult = 1024
		case 'm':
			mult = 1024 * 1024
		case 'g':
			mult = 1024 * 1024 * 1024
		case 't':
			mult = 1024 * 1024 * 1024 * 1024
		default:
			return 0, false
		}
	default:
		return 0, false
	}
	if n > math.MaxInt64/mult {
		return math.MaxInt64, true
	}
	return n * mult, true
}

func formatDurationGUCParam(d time.Duration) string {
	ms := d.Milliseconds()
	if ms <= 0 && d > 0 {
		ms = 1
	}
	return strconv.FormatInt(ms, 10) + "ms"
}

// initialParam is the value a fresh session has and RESET restores. Every
// setting starts at its fixed initial value unless the server overrides it.
// initialParamView returns the initial value for name, potentially aliasing
// s.resetValues. Callers must not retain the returned string across resetValues
// mutation.
func (s *session) initialParamView(name string, p *parameter) string {
	if s.resetValues != nil {
		if v, ok := s.resetValues.Get(byteview.Bytes(name)); ok {
			return byteview.String(v)
		}
	}
	return s.builtinInitialParam(name, p)
}

func (s *session) initialParam(name string, p *parameter) string {
	if s.resetValues != nil {
		if v, ok := s.resetValues.Get(byteview.Bytes(name)); ok {
			return string(v)
		}
	}
	return s.builtinInitialParam(name, p)
}

func (s *session) builtinInitialParam(name string, p *parameter) string {
	switch name {
	case typedResultsParameter:
		if s.server.opts.DefaultTypedResults {
			return "on"
		}
	case "idle_session_timeout":
		if s.server.opts.IdleSessionTimeout > 0 {
			return formatDurationGUCParam(s.server.opts.IdleSessionTimeout)
		}
	case "idle_in_transaction_session_timeout":
		if s.server.opts.IdleInTransactionSessionTimeout > 0 {
			return formatDurationGUCParam(s.server.opts.IdleInTransactionSessionTimeout)
		}
	case "statement_timeout":
		if s.server.opts.StatementTimeout > 0 {
			return formatDurationGUCParam(s.server.opts.StatementTimeout)
		}
	}
	return p.initial
}

func (s *session) durationParam(name string) time.Duration {
	switch name {
	case "statement_timeout":
		return s.statementTimeout
	case "idle_session_timeout":
		return s.idleSessionTimeout
	case "idle_in_transaction_session_timeout":
		return s.idleInTxTimeout
	}
	raw, ok := s.getParamView(name)
	if !ok || raw == "" || raw == "0" {
		return 0
	}
	ms, err := parsePGDurationMillis(raw)
	if err != nil || ms <= 0 {
		return 0
	}
	return time.Duration(ms) * time.Millisecond
}

// isTransactionShowParameter reports the SHOW parameters that describe the
// open transaction, which are read when the statement executes rather than
// when it is prepared.
func isTransactionShowParameter(name string) bool {
	switch len(name) {
	case 21:
		return eqFoldASCIIUpper(name, "TRANSACTION_ISOLATION") || eqFoldASCIIUpper(name, "TRANSACTION_READ_ONLY")
	case 22:
		return eqFoldASCIIUpper(name, "TRANSACTION_DEFERRABLE")
	default:
		return false
	}
}

// showResult builds the one-row, one-column result SHOW returns.
func (s *session) showResult(name string) (*fixedResult, error) {
	// Outside a block each statement is a transaction of its own, begun
	// with the session's default modes, so those are what SHOW reports.
	inBlock := s.sql != nil && s.sql.State() != sqldriver.SessionIdle
	if eqFoldASCIIUpper(name, "TRANSACTION_READ_ONLY") {
		on := s.boolParam("default_transaction_read_only")
		if inBlock {
			on = s.transactionReadOnly
		}
		return &fixedResult{cols: textCols("transaction_read_only"), rows: [][]*string{{strPtr(boolSetting(on))}}, tag: "SHOW"}, nil
	}
	if eqFoldASCIIUpper(name, "TRANSACTION_DEFERRABLE") {
		on := s.boolParam("default_transaction_deferrable")
		if inBlock {
			on = s.transactionDeferrable
		}
		return &fixedResult{cols: textCols("transaction_deferrable"), rows: [][]*string{{strPtr(boolSetting(on))}}, tag: "SHOW"}, nil
	}
	if eqFoldASCIIUpper(name, "TRANSACTION_ISOLATION") {
		isoRaw, _ := s.getParamView("default_transaction_isolation")
		level, uncommitted, _ := parseIsolationName(isoRaw)
		if inBlock {
			level, uncommitted = s.transactionIsolation, s.transactionUncommitted
		}
		return &fixedResult{cols: textCols("transaction_isolation"), rows: [][]*string{{strPtr(isolationName(level, uncommitted))}}, tag: "SHOW"}, nil
	}
	if eqFoldASCIIUpper(name, "WAL_SYNC_METHOD") {
		return &fixedResult{cols: textCols("wal_sync_method"), rows: [][]*string{{strPtr(pageio.EffectiveWALSyncMethod().String())}}, tag: "SHOW"}, nil
	}
	if eqFoldASCIIUpper(name, "ALL") {
		result := &fixedResult{
			cols: []column{
				{name: "name", typ: typeText},
				{name: "setting", typ: typeText},
				{name: "description", typ: typeText},
			},
			tag: "SHOW",
		}
		for canonical, p := range parameters {
			if p.setting != nil && p.setting.Flags&settings.FlagNoShowAll != 0 {
				continue
			}
			value := s.getParam(canonical)
			desc := p.why
			if p.setting != nil {
				desc = p.setting.Short
			}
			result.rows = append(result.rows, []*string{
				strPtr(canonical), strPtr(value), strPtr(desc),
			})
		}
		result.rows = append(result.rows, []*string{
			strPtr("wal_sync_method"),
			strPtr(pageio.EffectiveWALSyncMethod().String()),
			strPtr("WAL sync primitive aligned with PostgreSQL platform defaults (fdatasync on Linux, fsync on Darwin/Windows, or opt-in fsync_writethrough)"),
		})
		sortRowsByFirstColumn(result.rows)
		return result, nil
	}
	setting, resolveErr := resolveSetting(name)
	if resolveErr != nil {
		// SHOW never creates a placeholder, so an invalid custom name is
		// simply not there: PostgreSQL's find_option reports 42704.
		return nil, unrecognizedParameter(name)
	}
	canonical := setting.name
	switch setting.class {
	case settingUnprovided:
		return nil, unsupportedParameter(name)
	case settingCustom:
		// A placeholder exists once SET, RESET or set_config has named it.
		if !s.hasParam(canonical) {
			return nil, unrecognizedParameter(name)
		}
	}
	value := s.getParam(canonical)
	return &fixedResult{
		cols: []column{{name: canonical, typ: typeText}},
		rows: [][]*string{{strPtr(value)}},
		tag:  "SHOW",
	}, nil
}

func strPtr(s string) *string { return &s }

// sortRowsByFirstColumn keeps SHOW ALL deterministic. Go's map iteration is
// randomized, and a result set whose row order changed between calls would make
// every test of it flaky and every diff of its output noise.
func sortRowsByFirstColumn(rows [][]*string) {
	slices.SortFunc(rows, func(a, b []*string) int { return strings.Compare(*a[0], *b[0]) })
}

// applySet assigns or resets a run-time parameter, announcing the change when
// the parameter is one clients cache.
func (s *session) applySet(cmd setCommand) error {
	if cmd.transaction != nil {
		return s.applySetTransaction(cmd.transaction)
	}
	inTx := s.sql != nil && s.sql.State() != sqldriver.SessionIdle
	if cmd.all {
		// RESET ALL names no parameter, so inside a transaction it is refused
		// only when it would actually move vibedb.read_policy or
		// vibedb.read_staleness; otherwise both are already at their defaults
		// and are left alone.
		if inTx && (s.readPolicy != ReadPolicyStrong || s.readStaleness != DefaultReadStaleness) {
			return readSettingInTransaction(readPolicyParameter + " and " + readStalenessParameter)
		}
		if !inTx {
			if err := s.resetReadSettings(); err != nil {
				return err
			}
		}
		for name, p := range parameters {
			if name == readPolicyParameter || name == readStalenessParameter || p.fixed {
				continue
			}
			s.saveTxParam(name, inTx, cmd.local)
			s.setParameter(name, p, s.initialParamView(name, p))
		}
		if s.params != nil {
			var custom []string
			s.params.Iterate(func(key, _ []byte) bool {
				if _, provided := parameters[byteview.String(key)]; !provided {
					custom = append(custom, string(key))
				}
				return true
			})
			for _, name := range custom {
				s.saveTxParam(name, inTx, cmd.local)
				s.setParameter(name, customParameter, "")
			}
		}
		return nil
	}
	setting, err := resolveSettable(cmd.name)
	if err != nil {
		return err
	}
	if err := s.settingPrivilege(setting.p); err != nil {
		return err
	}
	canonical, p := setting.name, setting.p
	if cmd.args > 1 && (p.setting == nil || p.setting.Flags&settings.FlagListInput == 0) {
		if cmd.local && !inTx {
			s.w.noticeResponse("WARNING", sqlstateNoActiveTransaction,
				"SET LOCAL can only be used in transaction blocks")
		}
		return newError(sqlstateInvalidParameterValue,
			fmt.Sprintf("SET %s takes only one argument", canonical))
	}
	if cmd.local && !inTx {
		// PostgreSQL warns and changes nothing: a SET LOCAL outside a block
		// would last only to the end of its own implicit transaction.
		s.w.noticeResponse("WARNING", sqlstateNoActiveTransaction,
			"SET LOCAL can only be used in transaction blocks")
		return nil
	}
	value := cmd.value
	if cmd.reset {
		value = s.initialParamView(canonical, p)
	} else if p.check != nil {
		if err := p.check(value); err != nil {
			return newError(sqlstateInvalidParameterValue, err.Error())
		}
	}
	if canonical == readPolicyParameter {
		if inTx {
			return readSettingInTransaction(readPolicyParameter)
		}
		policy, _ := parseReadPolicy(value)
		return s.setReadPolicy(policy)
	}
	if canonical == readStalenessParameter {
		if inTx {
			return readSettingInTransaction(readStalenessParameter)
		}
		return s.setReadStaleness(value)
	}
	s.saveTxParam(canonical, inTx, cmd.local)
	s.setParameter(canonical, p, value)
	return nil
}

func readSettingInTransaction(names string) *pgError {
	return newError(sqlstateActiveSQLTransaction,
		names+" cannot be changed inside a transaction block").
		withHint("set it before BEGIN; every statement inside a transaction block reads strong")
}

// setReadPolicy changes the session's vibedb.read_policy outside a
// transaction block. The backend accepts the policy before the parameter
// moves, so a refusal leaves both exactly as they were.
func (s *session) setReadPolicy(policy ReadPolicy) error {
	if err := s.applyReadPolicy(policy); err != nil {
		return err
	}
	s.readPolicy = policy
	s.setParameter(readPolicyParameter, parameters[readPolicyParameter], readPolicyName(policy))
	return nil
}

// setReadStaleness changes the session's vibedb.read_staleness, already
// checked as a positive duration, outside a transaction block. Like the
// policy, the backend accepts the bound before the parameter moves. SHOW
// echoes the text as given, as it does for statement_timeout.
func (s *session) setReadStaleness(value string) error {
	staleness, _ := parseReadStaleness(value)
	if err := s.applyReadStaleness(staleness); err != nil {
		return err
	}
	s.readStaleness = staleness
	s.setParameter(readStalenessParameter, parameters[readStalenessParameter], value)
	return nil
}

// resetReadSettings returns both read settings to their defaults outside a
// transaction block, for RESET ALL and DISCARD ALL. Strong and the default
// bound are what every backend starts with, so a backend without the hook
// always reaches them as a no-op.
func (s *session) resetReadSettings() error {
	if err := s.setReadPolicy(ReadPolicyStrong); err != nil {
		return err
	}
	return s.setReadStaleness(parameters[readStalenessParameter].initial)
}

// applyReadStaleness makes staleness the backend's bound. It is a no-op when
// nothing changes, so a session that keeps the default never reaches the
// backend hook. A refusal is the backend saying the bound is unservable,
// which is an invalid value rather than a missing feature.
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
				parameters[readStalenessParameter].initial + " is available here")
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

// applyReadPolicy makes policy the backend's effective read policy. It is a
// no-op when nothing changes, so a session that never leaves strong never
// reaches the backend hook.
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

// syncTransactionReadPolicy re-derives the backend's effective policy after a
// transaction command: strong while an explicit block is open, the session
// value once the session is idle. Strong is always accepted, and a backend
// that later refuses a policy it accepted before is left strong with the
// parameter reset to match, the safe direction for both.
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
		s.setParameter(readPolicyParameter, parameters[readPolicyParameter], readPolicyName(ReadPolicyStrong))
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
			p, ok := parameters[name]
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

// rollbackTxParams reverts, newest first, every parameter change journaled
// after mark: ROLLBACK TO undoes the SET, SET LOCAL and set_config calls made
// since its savepoint, as PostgreSQL does, and reports each restored value a
// client caches. A placeholder the savepoint created stays, reading empty.
func (s *session) rollbackTxParams(mark int) {
	for i := len(s.txParamUndo) - 1; i >= mark; i-- {
		undo := s.txParamUndo[i]
		p, ok := parameters[undo.name]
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

// applySetTransaction applies SET TRANSACTION, SET [LOCAL]
// transaction_isolation / transaction_read_only / transaction_deferrable, and
// SET SESSION CHARACTERISTICS AS TRANSACTION. The session form sets the
// default_transaction_* parameters later BEGINs read.
//
// The transaction forms pass PostgreSQL's checks (variable.c
// check_transaction_isolation, check_transaction_read_only and
// check_transaction_deferrable) against two facts of the open block:
// transactionUsed, set when a statement that takes a snapshot has run, and
// the savepoint stack, non-empty inside a subtransaction. A change the block
// has not yet observed begins it again with the merged modes, exactly as if
// BEGIN had named them. READ ONLY after a query or inside a savepoint is
// applied to the live transaction in place, so its work is kept.
func (s *session) applySetTransaction(cmd *setTransaction) error {
	if cmd.session {
		if cmd.isolation {
			value := isolationName(cmd.mode.isolation, cmd.mode.uncommitted)
			if err := s.applySet(setCommand{name: "default_transaction_isolation", value: value}); err != nil {
				return err
			}
		}
		if cmd.mode.deferrableSet {
			if err := s.applySet(setCommand{name: "default_transaction_deferrable", value: boolSetting(cmd.mode.deferrable)}); err != nil {
				return err
			}
		}
		if cmd.access {
			value := "off"
			if cmd.mode.readOnly {
				value = "on"
			}
			if err := s.applySet(setCommand{name: "default_transaction_read_only", value: value}); err != nil {
				return err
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
