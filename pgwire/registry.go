package pgwire

import (
	"cmp"
	"context"
	"slices"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/settings"
	"github.com/thesyncim/vibejson/x/byteview"
)

// The settings registry (internal/settings) is the single list of run-time
// settings: name, type, unit, bounds, context, category and description. The
// parameters table in command.go keeps what only this protocol layer knows
// (custom checks with protocol-specific messages, the safety argument for a
// parameter whose feature does not exist here). init links every table entry
// to its definition and adds a table entry for every registry setting the
// table does not list, so a setting defined once in the registry is settable,
// shown and validated here without a second declaration.
type paramIndexEntry struct {
	canonical string
	p         *parameter
}

// paramIndexTable maps lowercase parameter names to indices in
// parameters. It is populated once in init after every settings.All
// entry has been registered, sorted by canonical name, and is strictly
// read-only thereafter.
var (
	paramIndexTable    bytemap.Table[uint32]
	parameters         []paramIndexEntry
	readPolicyParam    *parameter
	readStalenessParam *parameter
)

func init() {
	defs := settings.All()
	parameters = make([]paramIndexEntry, 0, len(initialParameters)+len(defs))
	paramIndexTable.Reserve(len(initialParameters) + len(defs))
	for _, e := range initialParameters {
		idx := uint32(len(parameters))
		parameters = append(parameters, e)
		paramIndexTable.PutString(asciiLowerIfUpper(e.canonical), idx)
	}
	for _, def := range defs {
		if idx, ok := getLowerBytemap(&paramIndexTable, def.Name); ok {
			parameters[idx].p.setting = def
			continue
		}
		idx := uint32(len(parameters))
		parameters = append(parameters, paramIndexEntry{
			canonical: def.Name,
			p: &parameter{
				report:  def.Report(),
				initial: def.Default,
				check:   registryCheck(def),
				fixed:   def.Context == settings.ContextInternal,
				setting: def,
				why:     def.Short,
			},
		})
		paramIndexTable.PutString(asciiLowerIfUpper(def.Name), idx)
	}
	slices.SortFunc(parameters, func(a, b paramIndexEntry) int {
		return cmp.Compare(a.canonical, b.canonical)
	})
	paramIndexTable.Reset()
	for i, e := range parameters {
		paramIndexTable.PutString(asciiLowerIfUpper(e.canonical), uint32(i))
	}
	readPolicyParam, _ = parameterByName(readPolicyParameter)
	readStalenessParam, _ = parameterByName(readStalenessParameter)
}

func parameterByName(name string) (*parameter, bool) {
	if idx, ok := getLowerBytemap(&paramIndexTable, name); ok {
		e := parameters[idx]
		if e.canonical == name {
			return e.p, true
		}
	}
	return nil, false
}

// getLowerBytemap performs a case-insensitive ASCII lookup in t without
// allocating for keys up to 64 bytes.
func getLowerBytemap[V any](t *bytemap.Table[V], s string) (V, bool) {
	if v, ok := t.GetString(s); ok {
		return v, true
	}
	if !hasASCIIUpper(s) {
		var zero V
		return zero, false
	}
	var stack [64]byte
	if len(s) <= len(stack) {
		for i := range len(s) {
			c := s[i]
			if c >= 'A' && c <= 'Z' {
				c += 'a' - 'A'
			}
			stack[i] = c
		}
		return t.Get(stack[:len(s)])
	}
	return t.GetString(strings.ToLower(s))
}

// lookupParameterFast resolves name case-insensitively against parameters in
// O(1) without allocating on common names (<= 64 bytes).
func lookupParameterFast(name string) (string, *parameter, bool) {
	if idx, ok := getLowerBytemap(&paramIndexTable, name); ok {
		e := parameters[idx]
		return e.canonical, e.p, true
	}
	return name, nil, false
}

// registryCheck validates a value with the registry's parser, which reports
// PostgreSQL's messages and ranges.
func registryCheck(def *settings.Setting) func(string) error {
	return func(v string) error {
		_, err := def.Parse(v)
		return err
	}
}

// BackendSessionSuperuser is implemented by a BackendSession with roles.
// IsSuperuser reports whether the current role is a superuser. A backend
// without it has no roles, and its single user may set every parameter.
type BackendSessionSuperuser interface {
	IsSuperuser() bool
}

func (s *session) isSuperuser() bool {
	if provider, ok := s.sql.(BackendSessionSuperuser); ok {
		return provider.IsSuperuser()
	}
	return true
}

// settingPrivilege is PostgreSQL's refusal of SET or RESET by a session that
// may not change p: a superuser-context limit needs a superuser (42501), and
// a backend-context one is fixed at connection start (55P02). Settings that
// govern a role must not be liftable by the role itself.
func (s *session) settingPrivilege(p *parameter) error {
	if p == nil || p.setting == nil || p.setting.Context == settings.ContextUser {
		return nil
	}
	if err := settings.CheckSet(p.setting, s.isSuperuser()); err != nil {
		return asPGError(err)
	}
	return nil
}

// checkStartupPrivileges refuses a startup-packet value the login role may not
// set, once the backend can say who that role is. PostgreSQL applies the same
// privilege to a startup option as to SET, except that backend-context
// settings may be given there.
func (s *session) checkStartupPrivileges() error {
	if s.paramSources == nil || s.paramSources.Len() == 0 {
		return nil
	}
	superuser := -1
	var denied string
	s.paramSources.Iterate(func(k []byte, src settings.Source) bool {
		if src != settings.SourceClient {
			return true
		}
		name := byteview.String(k)
		p, ok := parameterByName(name)
		if !ok || p.setting == nil {
			return true
		}
		switch p.setting.Context {
		case settings.ContextSuperuser, settings.ContextSuperuserBackend:
		default:
			return true
		}
		if superuser < 0 {
			superuser = 0
			if s.isSuperuser() {
				superuser = 1
			}
		}
		if superuser == 0 {
			denied = string(k)
			return false
		}
		return true
	})
	if denied != "" {
		return fatal(sqlstateInsufficientPrivilege,
			"permission denied to set parameter \""+denied+"\"")
	}
	return nil
}

// BackendSettingCatalog is implemented by a BackendSession whose catalog
// stores setting defaults; it serves pg_db_role_setting.
type BackendSettingCatalog interface {
	SettingCatalog(context.Context) (settings.Catalog, error)
}

// buildSettingsRows serves pg_settings: one row per parameter with the
// session's value in the setting's base unit and the source it came from.
func (s *session) buildSettingsRows() ([]column, [][]*string) {
	cols := textCols("name", "setting", "unit", "category", "short_desc", "extra_desc",
		"context", "vartype", "source", "min_val", "max_val", "enumvals",
		"boot_val", "reset_val", "sourcefile", "sourceline", "pending_restart")
	b := newCatalogRowBuilder(len(cols), len(parameters))
	for _, e := range parameters {
		name, p := e.canonical, e.p
		def := p.setting
		if def == nil || def.Flags&settings.FlagNoShowAll != 0 {
			continue
		}
		base := func(text string) string {
			if v, err := def.Parse(text); err == nil {
				return def.BaseText(v)
			}
			return text
		}
		unit := def.Unit.String()
		var minVal, maxVal, enumVals string
		switch def.Kind {
		case settings.KindInt:
			minVal = strconv.FormatFloat(def.Min, 'f', -1, 64)
			maxVal = strconv.FormatFloat(def.Max, 'f', -1, 64)
		case settings.KindReal:
			minVal = strconv.FormatFloat(def.Min, 'g', -1, 64)
			maxVal = strconv.FormatFloat(def.Max, 'g', -1, 64)
		case settings.KindEnum:
			enumVals = "{" + strings.Join(def.Enum, ",") + "}"
		}
		b.add(name)
		b.add(base(s.getParam(name)))
		b.addOpt(unit, unit != "")
		b.add(def.Category)
		b.add(def.Short)
		b.addNull()
		b.add(def.Context.String())
		b.add(def.Kind.String())
		b.add(s.paramSource(name, p).String())
		b.addOpt(minVal, minVal != "")
		b.addOpt(maxVal, maxVal != "")
		b.addOpt(enumVals, enumVals != "")
		b.add(base(def.Default))
		b.add(base(s.initialParam(name, p)))
		b.addNull()
		b.addNull()
		b.add("f")
	}
	rows := b.materialize()
	return cols, rows
}

// paramSource reports where the session's value of name came from.
func (s *session) paramSource(name string, p *parameter) settings.Source {
	cur, _ := s.getParamView(name)
	if cur != s.initialParamView(name, p) {
		return settings.SourceSession
	}
	if s.paramSources != nil {
		if src, ok := s.paramSources.Get(byteview.Bytes(name)); ok {
			return src
		}
	}
	if s.serverOverrides(name) {
		return settings.SourceServer
	}
	return settings.SourceDefault
}

// buildDBRoleSettingRows serves pg_db_role_setting from the catalog: one row
// per (database, role) scope with its name=value list. vibedb's catalog has no
// object identifiers, so setdatabase and setrole carry names; an empty name
// means every database or every role, where PostgreSQL stores OID 0.
func (s *session) buildDBRoleSettingRows() ([]column, [][]*string, error) {
	cols := textCols("setdatabase", "setrole", "setconfig")
	provider, ok := s.sql.(BackendSettingCatalog)
	if !ok {
		return cols, nil, nil
	}
	catalog, err := provider.SettingCatalog(s.operationContext())
	if err != nil {
		return nil, nil, err
	}
	rows := make([][]*string, 0, len(catalog.DBRole))
	for _, row := range catalog.DBRole {
		items := make([]string, len(row.Config))
		for i, e := range row.Config {
			items[i] = quoteArrayElement(e.Name + "=" + e.Value)
		}
		rows = append(rows, []*string{strPtr(row.Database), strPtr(row.Role), strPtr("{" + strings.Join(items, ",") + "}")})
	}
	return cols, rows, nil
}

// quoteArrayElement renders one text[] element in PostgreSQL's array output.
func quoteArrayElement(v string) string {
	if v != "" && !strings.ContainsAny(v, "{},\"\\ \t\n") && !eqFoldASCIIUpper(v, "NULL") {
		return v
	}
	return `"` + strings.NewReplacer(`\`, `\\`, `"`, `\"`).Replace(v) + `"`
}

// BackendSessionWriteLimits is implemented by a BackendSession that enforces
// per-transaction write limits.
type BackendSessionWriteLimits interface {
	SetTransactionWriteLimits(keys, bytes int64) error
}

// applyLimitParam forwards a limit setting's new value to the backend and
// reports whether name was one. It runs on SET, RESET and session start,
// never per statement.
func (s *session) applyLimitParam(name, value string) bool {
	switch name {
	case settings.MaxTransactionWriteKeys, settings.MaxTransactionWriteBytes,
		settings.MaxStatementsPerSecond, settings.MaxBytesPerSecond, settings.TempFileLimit,
		settings.MaxResultRows, settings.MaxResultBytes:
	default:
		return false
	}
	def, _ := settings.Lookup(name)
	v, err := def.Parse(value)
	if err != nil {
		return true
	}
	switch name {
	case settings.MaxResultRows:
		s.resultRows = v.Int
		s.pushResultLimits()
		return true
	case settings.MaxResultBytes:
		s.resultBytes = def.Bytes(v.Int)
		s.pushResultLimits()
		return true
	case settings.TempFileLimit:
		switch {
		case v.Int < 0:
			s.tempFileLimit = -1
		case v.Int == 0:
			// PostgreSQL's 0 allows no temporary file at all. The executor
			// reads a zero quota as its default, so pass the smallest
			// positive one: no spill run fits in a byte.
			s.tempFileLimit = 1
		default:
			s.tempFileLimit = def.Bytes(v.Int)
		}
		s.pushTempFileLimit()
		return true
	case settings.MaxStatementsPerSecond:
		s.stmtRate = v.Int
		s.bindRate()
		return true
	case settings.MaxBytesPerSecond:
		s.byteRate = def.Bytes(v.Int)
		s.bindRate()
		return true
	}
	if name == settings.MaxTransactionWriteKeys {
		s.txWriteKeys = v.Int
	} else {
		s.txWriteBytes = def.Bytes(v.Int)
	}
	s.pushWriteLimits()
	return true
}

// BackendSessionTempFileLimit receives temp_file_limit in bytes, -1 for
// unlimited: the bound on the live temporary files of one statement's sorts
// and groupings.
type BackendSessionTempFileLimit interface {
	SetTempFileLimit(bytes int64) error
}

// pushTempFileLimit hands temp_file_limit to the backend session; negotiate
// calls it once the session exists, so the unlimited default replaces any
// backend default.
func (s *session) pushTempFileLimit() {
	if setter, ok := s.sql.(BackendSessionTempFileLimit); ok {
		_ = setter.SetTempFileLimit(s.tempFileLimit)
	}
}

// pushResultLimits hands the session's materialized-result limits to the
// backend: the tighter of the server's bound and the session settings, where
// zero or a negative value is unlimited. Before negotiate opens the backend
// session it is a no-op, and negotiate pushes the startup values.
func (s *session) pushResultLimits() {
	if s.sql == nil {
		return
	}
	rows := tighterResultLimit(int64(s.server.opts.MaxResultRows), s.resultRows)
	bytes := tighterResultLimit(s.server.opts.MaxResultBytes, s.resultBytes)
	_ = s.sql.SetResultLimits(int(rows), bytes)
}

func tighterResultLimit(server, setting int64) int64 {
	if server <= 0 {
		server = UnlimitedResults
	}
	if setting > 0 && (server == UnlimitedResults || setting < server) {
		return setting
	}
	return server
}

// pushWriteLimits hands the cached write limits to the backend session. Before
// negotiate opens that session (startup-packet options) it is a no-op, and
// negotiate pushes the startup values once the session exists.
func (s *session) pushWriteLimits() {
	if setter, ok := s.sql.(BackendSessionWriteLimits); ok {
		_ = setter.SetTransactionWriteLimits(s.txWriteKeys, s.txWriteBytes)
	}
}
