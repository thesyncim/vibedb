package pgwire

import (
	"context"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/settings"
	"github.com/thesyncim/vibejson/x/byteview"
)

// BackendSessionDefaults is implemented by a BackendSession whose catalog
// persists ALTER SYSTEM, ALTER DATABASE and ALTER ROLE ... SET defaults.
// SessionDefaults returns the defaults that apply to this session's database
// and login role, lowest precedence first. It is called once, when the
// session starts.
type BackendSessionDefaults interface {
	SessionDefaults(context.Context) ([]settings.Applied, error)
}

// alterSettingTag is the command tag of ALTER SYSTEM / DATABASE / ROLE ...
// SET: the statement's first two words.
func alterSettingTag(src string) string {
	sc := newScanner(src, nil)
	sc.word() // ALTER
	switch second := sc.word(); {
	case eqFoldASCIIUpper(second, "SYSTEM"):
		return "ALTER SYSTEM"
	case eqFoldASCIIUpper(second, "DATABASE"):
		return "ALTER DATABASE"
	}
	return "ALTER ROLE"
}

// applyCatalogDefaults applies the backend's persisted defaults as this
// session's reset values. A value from the startup packet outranks every
// catalog default, and a server flag outranks ALTER SYSTEM, as in PostgreSQL.
// A default this server cannot apply is skipped, as PostgreSQL skips an
// invalid pg_db_role_setting entry with a warning instead of refusing the
// connection.
func (s *session) applyCatalogDefaults(ctx context.Context) error {
	provider, ok := s.sql.(BackendSessionDefaults)
	if !ok {
		return nil
	}
	defaults, err := provider.SessionDefaults(ctx)
	if err != nil || len(defaults) == 0 {
		return err
	}
	for _, d := range defaults {
		canonical, p, ok := lookupParameterFast(d.Name)
		if !ok {
			continue
		}
		if s.paramSources != nil {
			if src, ok := s.paramSources.Get(byteview.Bytes(canonical)); ok && src == settings.SourceClient {
				continue
			}
		}
		if d.Source == settings.SourceSystem && s.serverOverrides(canonical) {
			continue
		}
		if p.check != nil && p.check(d.Value) != nil {
			continue
		}
		switch canonical {
		case readPolicyParameter:
			policy, ok := parseReadPolicy(d.Value)
			if !ok {
				continue
			}
			s.readPolicy = policy
		case readStalenessParameter:
			bound, ok := parseReadStaleness(d.Value)
			if !ok {
				continue
			}
			s.readStaleness = bound
		}
		s.setParamRaw(canonical, d.Value)
		s.updateCachedParam(canonical, d.Value)
		s.setResetValue(canonical, d.Value, d.Source)
	}
	return nil
}

// setResetValue records value as the one RESET restores for name, and where
// it came from.
func (s *session) setResetValue(name, value string, src settings.Source) {
	if s.resetValues == nil {
		s.resetValues = bytemap.NewBytesTable(4)
		s.paramSources = bytemap.NewTable[settings.Source](4)
	}
	key := byteview.Bytes(name)
	s.resetValues.Put(key, byteview.Bytes(value))
	s.paramSources.Put(key, src)
}

// serverOverrides reports whether a server flag of this process sets name.
func (s *session) serverOverrides(name string) bool {
	opts := &s.server.opts
	switch name {
	case typedResultsParameter:
		return opts.DefaultTypedResults
	case "idle_session_timeout":
		return opts.IdleSessionTimeout > 0
	case "idle_in_transaction_session_timeout":
		return opts.IdleInTransactionSessionTimeout > 0
	case "statement_timeout":
		return opts.StatementTimeout > 0
	}
	return false
}

// BackendSessionConnectionLimit is implemented by a BackendSession whose login
// role can carry a CONNECTION LIMIT. ConnectionLimit returns the limit, or -1
// when the role has none or is a superuser (exempt, as in PostgreSQL).
type BackendSessionConnectionLimit interface {
	ConnectionLimit() int
}

// admitRoleConnection enforces the login role's CONNECTION LIMIT against the
// sessions this server has already admitted for the same user. It counts
// only when the role has a limit, so an unlimited role costs one interface
// check per connection and nothing afterwards.
func (s *session) admitRoleConnection() error {
	limit := -1
	if provider, ok := s.sql.(BackendSessionConnectionLimit); ok {
		limit = provider.ConnectionLimit()
	}
	if !s.server.admitRole(s, limit) {
		return fatal(sqlstateTooManyConnections,
			"too many connections for role \""+s.user+"\"")
	}
	return nil
}
