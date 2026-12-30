package pgwire

import (
	"fmt"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/bytemap"
	"github.com/thesyncim/vibekit/pageio"
	"github.com/thesyncim/vibekit/pgv3enc"
	"github.com/thesyncim/vibekit/settings"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"
)

func trimSpaceExact(s string) string {
	t := pgv3enc.TrimASCII(s)
	if len(t) > 0 && (t[0] >= 0x80 || t[len(t)-1] >= 0x80) {
		return strings.TrimSpace(t)
	}
	return t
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
		next, _ := parseBoolSetting(trimGUCQuoted(value))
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
	case "server_version":
		return s.server.effectiveServerVersion()
	case "server_version_num":
		return s.server.effectiveServerVersionNum()
	}
	return p.initial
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

func singleTextResult(col, val, tag string) *fixedResult {
	return &fixedResult{
		cols: []column{{name: col, typ: typeText}},
		rows: singleRowFixed([]string{val}, nil),
		tag:  tag,
	}
}

// showResult builds the one-row, one-column result SHOW returns.
func (s *session) showResult(name string) (*fixedResult, error) {
	// Outside a block each statement is a transaction of its own, begun
	// with the session's default modes, so those are what SHOW reports.
	inBlock := s.sql != nil && s.sql.State() != sqldriver.SessionIdle
	if eqFoldASCIIUpper(name, "TRANSACTION_READ_ONLY") || eqFoldASCIIUpper(name, "TRANSACTION_DEFERRABLE") {
		col, on := "transaction_read_only", s.transactionReadOnly
		if eqFoldASCIIUpper(name, "TRANSACTION_DEFERRABLE") {
			col, on = "transaction_deferrable", s.transactionDeferrable
		}
		if !inBlock {
			on = s.boolParam("default_" + col)
		}
		return singleTextResult(col, boolSetting(on), "SHOW"), nil
	}
	if eqFoldASCIIUpper(name, "TRANSACTION_ISOLATION") {
		isoRaw, _ := s.getParamView("default_transaction_isolation")
		level, uncommitted, _ := parseIsolationName(isoRaw)
		if inBlock {
			level, uncommitted = s.transactionIsolation, s.transactionUncommitted
		}
		return singleTextResult("transaction_isolation", isolationName(level, uncommitted), "SHOW"), nil
	}
	if eqFoldASCIIUpper(name, "WAL_SYNC_METHOD") {
		return singleTextResult("wal_sync_method", pageio.EffectiveWALSyncMethod().String(), "SHOW"), nil
	}
	if eqFoldASCIIUpper(name, "ALL") {
		cols := []column{
			{name: "name", typ: typeText},
			{name: "setting", typ: typeText},
			{name: "description", typ: typeText},
		}
		b := newCatalogRowBuilder(3, len(parameters)+1)
		for _, e := range parameters {
			canonical, p := e.canonical, e.p
			if p.setting != nil && p.setting.Flags&settings.FlagNoShowAll != 0 {
				continue
			}
			value := s.getParam(canonical)
			desc := p.why
			if p.setting != nil {
				desc = p.setting.Short
			}
			b.add(canonical)
			b.add(value)
			b.add(desc)
		}
		b.add("wal_sync_method")
		b.add(pageio.EffectiveWALSyncMethod().String())
		b.add("WAL sync primitive aligned with PostgreSQL platform defaults (fdatasync on Linux, fsync on Darwin/Windows, or opt-in fsync_writethrough)")
		rows := b.materialize()
		sortRowsByFirstColumn(&rows)
		return &fixedResult{
			cols: cols,
			rows: rows,
			tag:  "SHOW",
		}, nil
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
	return singleTextResult(canonical, s.getParam(canonical), "SHOW"), nil
}

// sortRowsByFirstColumn keeps SHOW ALL deterministic.
func sortRowsByFirstColumn(rows *fixedRows) {
	if rows.nrows <= 1 {
		return
	}
	idxs := make([]int, rows.nrows)
	for i := range idxs {
		idxs[i] = i
	}
	ncols := rows.ncols
	slices.SortFunc(idxs, func(a, b int) int {
		return strings.Compare(rows.vals[a*ncols], rows.vals[b*ncols])
	})
	vals := make([]string, len(rows.vals))
	for dst, src := range idxs {
		copy(vals[dst*ncols:dst*ncols+ncols], rows.vals[src*ncols:src*ncols+ncols])
	}
	rows.vals = vals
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
		for _, e := range parameters {
			name, p := e.canonical, e.p
			if name == readPolicyParameter || name == readStalenessParameter || p.fixed || s.settingPrivilege(p) != nil {
				continue
			}
			s.saveTxParam(name, inTx, cmd.local)
			s.setParameter(name, p, s.initialParamView(name, p))
		}
		if s.params != nil {
			var custom []string
			s.params.Iterate(func(key, _ []byte) bool {
				if _, provided := parameterByName(byteview.String(key)); !provided {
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
