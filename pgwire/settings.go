package pgwire

import (
	"fmt"
	"strings"

	sqldriver "github.com/thesyncim/vibedb/sql/driver"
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

// resolveSetting resolves name, or returns PostgreSQL's error for a name that
// is unknown (42704) or an invalid custom name (42602).
func resolveSetting(name string) (resolvedSetting, *pgError) {
	if canonical, p, ok := lookupParameter(name); ok {
		return resolvedSetting{name: canonical, p: p, class: settingProvided}, nil
	}
	if strings.IndexByte(name, '.') >= 0 {
		if !validCustomParameterName(name) {
			return resolvedSetting{}, newError(sqlstateInvalidName,
				fmt.Sprintf("invalid configuration parameter name %q", name)).
				withDetail("Custom parameter names must be two or more simple identifiers separated by dots.")
		}
		prefix := name[:strings.IndexByte(name, '.')]
		for _, reserved := range reservedParameterPrefixes {
			if strings.EqualFold(prefix, reserved) {
				return resolvedSetting{}, newError(sqlstateInvalidName,
					fmt.Sprintf("invalid configuration parameter name %q", name)).
					withDetail(fmt.Sprintf("%q is a reserved prefix.", reserved))
			}
		}
		return resolvedSetting{name: strings.ToLower(name), p: customParameter, class: settingCustom}, nil
	}
	if context, ok := pgParameterContexts[strings.ToLower(name)]; ok {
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
func (s *session) currentSetting(name string, missingOK bool) (*string, error) {
	if strings.EqualFold(name, "all") {
		if missingOK {
			return nil, nil
		}
		return nil, unrecognizedParameter(name)
	}
	fixed, err := s.showResult(name)
	if err != nil {
		if pgErr, ok := err.(*pgError); ok && missingOK &&
			(pgErr.code == sqlstateUndefinedObject || pgErr.code == sqlstateInvalidName) {
			return nil, nil
		}
		return nil, err
	}
	if len(fixed.rows) != 1 || len(fixed.rows[0]) != 1 {
		return nil, unrecognizedParameter(name)
	}
	return fixed.rows[0][0], nil
}

// setConfig is set_config(name, value, is_local): SET, or SET LOCAL when
// isLocal, through the same registry path, returning the parameter's new
// value. A NULL value resets the parameter. As in PostgreSQL, a local change
// outside a transaction block lasts only for its own statement, so it changes
// nothing that a later statement can see, and it does not warn.
func (s *session) setConfig(name string, value *string, isLocal bool) (*string, error) {
	cmd := setCommand{name: name, local: isLocal}
	if value == nil {
		cmd.reset = true
	} else {
		cmd.value = *value
	}
	converted, isTransaction, err := transactionParameterSet(cmd)
	if err != nil {
		return nil, err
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
			return nil, err
		}
		if setting.class == settingCustom {
			if _, exists := s.params[setting.name]; !exists {
				s.setParameter(setting.name, customParameter, "")
			}
		}
		if value == nil {
			return s.currentSetting(name, false)
		}
		return value, nil
	}
	if err := s.applySet(cmd); err != nil {
		return nil, err
	}
	return s.currentSetting(name, false)
}
