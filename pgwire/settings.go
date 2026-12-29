package pgwire

import (
	"fmt"
	"strconv"
	"strings"

	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibekit/textscan"
)

// The run-time parameter registry has three kinds of name, resolved by
// resolveSetting for SET, RESET, SHOW, current_setting and set_config alike:
//
//   - a parameter this server provides, from the parameters table;
//   - a custom (dotted) placeholder, which PostgreSQL accepts for any
//     well-formed name outside a reserved prefix and which this server stores
//     with PostgreSQL's transactional semantics, so an application can keep
//     its own session state (SET app.tenant = ..., current_setting('app.tenant'));
//   - a PostgreSQL parameter this server does not provide, which is refused
//     with PostgreSQL's 55P02 when the parameter cannot change in a session at
//     all, and with 0A000 otherwise. Any other name is unknown: 42704.

// pgParameterContext is when PostgreSQL lets a parameter change.
type pgParameterContext uint8

const (
	// pgContextSession parameters may be changed by SET (user and
	// superuser contexts).
	pgContextSession pgParameterContext = iota + 1
	// pgContextBackend parameters are fixed at connection start.
	pgContextBackend
	// pgContextSighup parameters change only on configuration reload.
	pgContextSighup
	// pgContextPostmaster parameters change only on server restart.
	pgContextPostmaster
	// pgContextInternal parameters never change.
	pgContextInternal
)

type settingClass uint8

const (
	settingProvided settingClass = iota + 1
	settingCustom
	settingUnprovided
)

// customParameter is the table entry every custom placeholder shares: no
// check, no ParameterStatus report, and an empty initial value.
var customParameter = &parameter{why: "a custom placeholder parameter, stored for the session and read back by SHOW and current_setting"}

// resolvedSetting is a parameter name resolved against the registry.
type resolvedSetting struct {
	// name is the canonical spelling: the table's for a provided parameter,
	// lower case for a custom placeholder.
	name    string
	p       *parameter
	class   settingClass
	context pgParameterContext
}

// reservedParameterPrefixes are the namespaces whose parameters this server
// defines itself. As for an extension's prefix in PostgreSQL, an undefined
// name under one is invalid rather than a placeholder.
var reservedParameterPrefixes = [...]string{"vibedb", "hnsw", "pg_trgm", "ivfflat", "sparsevec"}

func eqFoldASCIIUpper(s, upper string) bool {
	if len(s) != len(upper) {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'a' && c <= 'z' {
			c -= 'a' - 'A'
		}
		if c != upper[i] {
			return false
		}
	}
	return true
}

func eqFoldASCIILower(s, lower string) bool {
	if len(s) != len(lower) {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		if c != lower[i] {
			return false
		}
	}
	return true
}

func hasPrefixFoldASCIIUpper(s, upper string) bool {
	return len(s) >= len(upper) && eqFoldASCIIUpper(s[:len(upper)], upper)
}

func hasSuffixFoldASCIIUpper(s, upper string) bool {
	return len(s) >= len(upper) && eqFoldASCIIUpper(s[len(s)-len(upper):], upper)
}

// matchLower returns a canonical ASCII literal, or "" when none matches.
func matchLower(s string, names ...string) string {
	for _, name := range names {
		if eqFoldASCIILower(s, name) {
			return name
		}
	}
	return ""
}

func asciiLowerIfUpper(s string) string {
	if !hasASCIIUpper(s) {
		return s
	}
	var b strings.Builder
	b.Grow(len(s))
	for i := range len(s) {
		b.WriteByte(textscan.Lower(s[i]))
	}
	return b.String()
}

func lookupPGParameterContext(name string) (pgParameterContext, bool) {
	return getLowerBytemap(&pgParameterContextTable, name)
}

// resolveSetting resolves name, or returns PostgreSQL's error for a name that
// is unknown (42704) or an invalid custom name (42602).
func resolveSetting(name string) (resolvedSetting, *pgError) {
	if canonical, p, ok := lookupParameterFast(name); ok {
		return resolvedSetting{name: canonical, p: p, class: settingProvided}, nil
	}
	if dot := strings.IndexByte(name, '.'); dot >= 0 {
		if !validCustomParameterName(name) {
			return resolvedSetting{}, newError(sqlstateInvalidName,
				fmt.Sprintf("invalid configuration parameter name %q", name)).
				withDetail("Custom parameter names must be two or more simple identifiers separated by dots.")
		}
		prefix := name[:dot]
		for _, reserved := range reservedParameterPrefixes {
			if eqFoldASCIILower(prefix, reserved) {
				return resolvedSetting{}, newError(sqlstateInvalidName,
					fmt.Sprintf("invalid configuration parameter name %q", name)).
					withDetail(fmt.Sprintf("%q is a reserved prefix.", reserved))
			}
		}
		return resolvedSetting{name: asciiLowerIfUpper(name), p: customParameter, class: settingCustom}, nil
	}
	if context, ok := lookupPGParameterContext(name); ok {
		return resolvedSetting{name: name, class: settingUnprovided, context: context}, nil
	}
	return resolvedSetting{}, unrecognizedParameter(name)
}

func unrecognizedParameter(name string) *pgError {
	return newError(sqlstateUndefinedObject,
		fmt.Sprintf("unrecognized configuration parameter %q", name))
}

// setRefusal is PostgreSQL's error for SET or RESET of a parameter that
// cannot change in a session, or nil when it can.
func (r resolvedSetting) setRefusal() *pgError {
	context := r.context
	if r.class == settingProvided && r.p.fixed {
		context = pgContextInternal
	}
	switch context {
	case pgContextInternal:
		return newError(sqlstateCantChangeRuntimeParam,
			fmt.Sprintf("parameter %q cannot be changed", r.name))
	case pgContextPostmaster:
		return newError(sqlstateCantChangeRuntimeParam,
			fmt.Sprintf("parameter %q cannot be changed without restarting the server", r.name))
	case pgContextSighup:
		return newError(sqlstateCantChangeRuntimeParam,
			fmt.Sprintf("parameter %q cannot be changed now", r.name))
	case pgContextBackend:
		return newError(sqlstateCantChangeRuntimeParam,
			fmt.Sprintf("parameter %q cannot be set after connection start", r.name))
	}
	if r.class == settingUnprovided {
		return unsupportedParameter(r.name)
	}
	return nil
}

// validCustomParameterName is PostgreSQL's valid_custom_variable_name: two
// or more simple identifiers separated by dots, each starting with a letter,
// underscore or non-ASCII byte and continuing with those, digits or '$'.
func validCustomParameterName(name string) bool {
	parts := 0
	start := true
	for i := 0; i < len(name); i++ {
		c := name[i]
		switch {
		case c == '.':
			if start {
				return false
			}
			start = true
			parts++
		case c == '_' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= 0x80:
			start = false
		case c >= '0' && c <= '9' || c == '$':
			if start {
				return false
			}
		default:
			return false
		}
	}
	return !start && parts >= 1
}

// resolveSettable resolves a name SET or RESET may change, or returns
// PostgreSQL's error for one it may not.
func resolveSettable(name string) (resolvedSetting, *pgError) {
	setting, err := resolveSetting(name)
	if err != nil {
		return resolvedSetting{}, err
	}
	if err := setting.setRefusal(); err != nil {
		return resolvedSetting{}, err
	}
	return setting, nil
}

// currentSetting is current_setting(name [, missing_ok]): the value SHOW
// reports. With missingOK an unknown or invalid name yields NULL instead of
// its error, as in PostgreSQL.
func (s *session) currentSetting(name string, missingOK bool) (catalogCell, error) {
	if eqFoldASCIIUpper(name, "ALL") {
		if missingOK {
			return catalogCell{}, nil
		}
		return catalogCell{}, unrecognizedParameter(name)
	}
	if _, resolveErr := resolveSetting(name); resolveErr != nil {
		if missingOK && (resolveErr.code == sqlstateUndefinedObject || resolveErr.code == sqlstateInvalidName) {
			return catalogCell{}, nil
		}
		return catalogCell{}, resolveErr
	}
	fixed, err := s.showResult(name)
	if err != nil {
		if pgErr, ok := err.(*pgError); ok && missingOK &&
			(pgErr.code == sqlstateUndefinedObject || pgErr.code == sqlstateInvalidName) {
			return catalogCell{}, nil
		}
		return catalogCell{}, err
	}
	if fixed.rows.nrows != 1 || fixed.rows.ncols != 1 {
		return catalogCell{}, unrecognizedParameter(name)
	}
	return fixed.rows.at(0, 0), nil
}

// setConfig is set_config(name, value, is_local): SET, or SET LOCAL when
// isLocal, through the same registry path, returning the parameter's new
// value. A NULL value resets the parameter. As in PostgreSQL, a local change
// outside a transaction block lasts only for its own statement, so it changes
// nothing that a later statement can see, and it does not warn.
func (s *session) setConfig(name string, value catalogCell, isLocal bool) (catalogCell, error) {
	cmd := setCommand{name: name, local: isLocal}
	if !value.valid {
		cmd.reset = true
	} else {
		cmd.value = value.val
	}
	converted, isTransaction, err := transactionParameterSet(cmd)
	if err != nil {
		return catalogCell{}, err
	}
	if isTransaction {
		cmd = converted
	}
	inTx := s.sql != nil && s.sql.State() != sqldriver.SessionIdle
	if isLocal && !inTx {
		if cmd.transaction != nil {
			return value, nil
		}
		setting, err := resolveSettable(name)
		if err != nil {
			return catalogCell{}, err
		}
		if setting.class == settingCustom {
			if !s.hasParam(setting.name) {
				s.setParameter(setting.name, customParameter, "")
			}
		}
		if !value.valid {
			return s.currentSetting(name, false)
		}
		return value, nil
	}
	if err := s.applySet(cmd); err != nil {
		return catalogCell{}, err
	}
	return s.currentSetting(name, false)
}

// settingCall is one set_config(name, value, is_local) or
// current_setting(name [, missing_ok]) item of a SELECT list. Arguments are
// literals, NULL, TRUE/FALSE or bound parameters, resolved at Execute.
type settingCall struct {
	setConfig bool
	args      []pgNotifyArg
	alias     string
}

// sessionSettingAdapter bridges pgwire's per-session parameter registry to
// query.SessionSettingProvider for general SQL expression evaluation.
type sessionSettingAdapter struct {
	s *session
}

func (a *sessionSettingAdapter) CurrentSetting(name string, missingOK bool) (string, bool, error) {
	cell, err := a.s.currentSetting(name, missingOK)
	if err != nil {
		return "", false, err
	}
	return cell.val, cell.valid, nil
}

func (a *sessionSettingAdapter) SetConfig(name, value string, valueValid, isLocal bool) (string, bool, error) {
	var cell catalogCell
	if valueValid {
		cell = cellVal(value)
	}
	out, err := a.s.setConfig(name, cell, isLocal)
	if err != nil {
		return "", false, err
	}
	return out.val, out.valid, nil
}

// parseSettingSelectCancelable recognizes SELECT followed by one or more
// [pg_catalog.]set_config / current_setting calls, each optionally aliased.
// It is how clients carry session state (PostgREST sends one SELECT of
// several set_config calls with bound values), so every call runs at Execute
// against the session's parameter registry. A list naming these functions
// with an argument this server cannot evaluate is refused rather than left
// to the SQL engine, whose set_config only echoes its value.
func parseSettingSelectCancelable(
	src string,
	check func() error,
) (calls []settingCall, wireParams int, recognized bool, err error) {
	return parseSettingSelectMode(src, check, false)
}

func parseSettingSelectMode(
	src string,
	check func() error,
	allowFallback bool,
) (calls []settingCall, wireParams int, recognized bool, err error) {
	s := newScanner(src, check)
	defer func() {
		if s.cancelErr != nil {
			calls, wireParams, recognized, err = nil, 0, false, s.cancelErr
		}
	}()
	if !eqFoldASCIIUpper(s.word(), "SELECT") {
		return nil, 0, false, nil
	}
	nextPositional := 0
	sawDollar, sawQ := false, false
	for {
		word := s.word()
		if eqFoldASCIIUpper(word, "PG_CATALOG") && s.symbol('.') {
			word = s.word()
		}
		var call settingCall
		switch {
		case eqFoldASCIIUpper(word, "SET_CONFIG"):
			call.setConfig, call.alias = true, "set_config"
		case eqFoldASCIIUpper(word, "CURRENT_SETTING"):
			call.alias = "current_setting"
		default:
			return nil, 0, false, nil
		}
		if !s.symbol('(') {
			return nil, 0, false, nil
		}
		for {
			arg, dollar, q, ok := s.parseSettingArg(&nextPositional)
			if !ok {
				if allowFallback {
					return nil, 0, false, nil
				}
				return nil, 0, true, newError(sqlstateFeatureNotSupported,
					call.alias+" arguments must be literals, NULL, TRUE, FALSE or bound parameters")
			}
			sawDollar, sawQ = sawDollar || dollar, sawQ || q
			if arg.isParam && arg.param > wireParams {
				wireParams = arg.param
			}
			call.args = append(call.args, arg)
			if !s.symbol(',') {
				break
			}
		}
		if !s.symbol(')') {
			return nil, 0, false, nil
		}
		if call.setConfig && len(call.args) != 3 ||
			!call.setConfig && len(call.args) != 1 && len(call.args) != 2 {
			return nil, 0, true, newError(sqlstateUndefinedFunction,
				fmt.Sprintf("function %s with %d arguments does not exist", call.alias, len(call.args)))
		}
		if alias, ok := s.parseAlias(); ok {
			call.alias = alias
		}
		calls = append(calls, call)
		if len(calls) > maxResultColumns {
			return nil, 0, true, newError(sqlstateProgramLimitExceeded, fmt.Sprintf(
				"a SELECT list may hold at most %d columns", maxResultColumns))
		}
		if !s.symbol(',') {
			break
		}
	}
	if !s.atEnd() {
		return nil, 0, false, nil
	}
	if sawDollar && sawQ {
		return nil, 0, true, errMixedPlaceholders
	}
	return calls, wireParams, true, nil
}

// parseSettingArg reads one argument: a string literal, NULL, TRUE, FALSE,
// $n or ?, with an optional string cast.
func (s *scanner) parseSettingArg(nextPositional *int) (arg pgNotifyArg, dollar, q, ok bool) {
	s.skip()
	if s.cancelErr != nil || s.pos >= len(s.src) {
		return pgNotifyArg{}, false, false, false
	}
	switch c := s.src[s.pos]; {
	case c == '\'':
		lit, ok := s.quoted()
		if !ok {
			return pgNotifyArg{}, false, false, false
		}
		arg = pgNotifyArg{literal: lit}
	case c == '$':
		s.pos++
		num, ok := s.number()
		idx, err := strconv.Atoi(num)
		if !ok || err != nil || idx <= 0 || idx > maxParameters {
			return pgNotifyArg{}, false, false, false
		}
		arg, dollar = pgNotifyArg{isParam: true, param: idx}, true
	case c == '?':
		s.pos++
		*nextPositional++
		arg, q = pgNotifyArg{isParam: true, param: *nextPositional}, true
	default:
		switch w := s.word(); {
		case eqFoldASCIIUpper(w, "NULL"):
			arg = pgNotifyArg{isNull: true}
		case eqFoldASCIIUpper(w, "TRUE"):
			arg = pgNotifyArg{literal: "true"}
		case eqFoldASCIIUpper(w, "FALSE"):
			arg = pgNotifyArg{literal: "false"}
		default:
			return pgNotifyArg{}, false, false, false
		}
	}
	if err := s.skipOptionalPGNotifyCast(); err != nil {
		return pgNotifyArg{}, false, false, false
	}
	return arg, dollar, q, true
}

// executeSettingSelect evaluates a set_config / current_setting list left to
// right, as PostgreSQL evaluates a target list, and returns its one row.
func (s *session) executeSettingSelect(p *portal) error {
	if s.takeCancel() {
		return s.queryCanceledError()
	}
	stmt := p.stmt
	if p.row == 0 {
		n := len(stmt.settingCalls)
		vals := make([]string, n)
		var valid []uint64
		for i, call := range stmt.settingCalls {
			args := make([]catalogCell, len(call.args))
			for j, arg := range call.args {
				v, null, err := resolvePGNotifyArg(arg, p.wireArgs)
				if err != nil {
					return err
				}
				if !null {
					args[j] = cellVal(v)
				}
			}
			value, err := s.evalSettingCall(call.setConfig, args)
			if err != nil {
				return err
			}
			vals[i] = value.val
			if !value.valid {
				if valid == nil {
					valid = make([]uint64, (n+63)>>6)
					for j := range i {
						valid[j>>6] |= uint64(1) << (j & 63)
					}
				}
			} else if valid != nil {
				valid[i>>6] |= uint64(1) << (i & 63)
			}
		}
		if err := s.w.fixedRow(stmt.cols, vals, valid, 0, p.formats); err != nil {
			return err
		}
		p.row = 1
	}
	_ = s.takeCancel()
	s.w.commandComplete(stmt.tag)
	return nil
}

func (s *session) evalSettingCall(setConfig bool, args []catalogCell) (catalogCell, error) {
	boolArg := func(v catalogCell) (bool, error) {
		if !v.valid {
			return false, nil
		}
		on, ok := parseBoolSetting(strings.TrimSpace(v.val))
		if !ok {
			return false, newError(sqlstateInvalidTextRepresentation,
				fmt.Sprintf("invalid input syntax for type boolean: %q", v.val))
		}
		return on, nil
	}
	if setConfig {
		if !args[0].valid {
			return catalogCell{}, newError(sqlstateNullValueNotAllowed, "SET requires parameter name")
		}
		isLocal, err := boolArg(args[2])
		if err != nil {
			return catalogCell{}, err
		}
		return s.setConfig(args[0].val, args[1], isLocal)
	}
	// current_setting is strict: a NULL argument yields NULL.
	if !args[0].valid || len(args) == 2 && !args[1].valid {
		return catalogCell{}, nil
	}
	missingOK := false
	if len(args) == 2 {
		var err error
		if missingOK, err = boolArg(args[1]); err != nil {
			return catalogCell{}, err
		}
	}
	return s.currentSetting(args[0].val, missingOK)
}

// boolParam reads a Boolean run-time parameter, already validated when it
// was set, as PostgreSQL's parse_bool does.
func (s *session) boolParam(name string) bool {
	raw, _ := s.getParamView(name)
	on, _ := parseBoolSetting(trimGUCQuoted(raw))
	return on
}

// boolSetting is a Boolean parameter value as SHOW spells it.
func boolSetting(on bool) string {
	if on {
		return "on"
	}
	return "off"
}
