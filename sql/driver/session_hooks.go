package driver

import (
	"context"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
)

// pgStatActivityColumns defines the canonical column order when expanding
// SELECT * FROM [pg_catalog.]pg_stat_activity.
var pgStatActivityColumns = []string{
	"pid",
	"datname",
	"usename",
	"application_name",
	"client_addr",
	"backend_start",
	"state",
	"query",
}

// pgStatStatementsColumns defines the canonical column order when expanding
// SELECT * FROM [pg_catalog.]pg_stat_statements.
var pgStatStatementsColumns = []string{
	"queryid",
	"datname",
	"usename",
	"calls",
	"total_exec_time",
	"min_exec_time",
	"max_exec_time",
	"mean_exec_time",
	`"rows"`,
	"query",
}

// SetSettingProvider installs the session-scoped GUC lookup/update callback
// used by current_setting() and set_config() during expression evaluation.
// Passing nil restores default behavior with zero per-expression overhead.
func (s *Session) SetSettingProvider(p query.SessionSettingProvider) {
	if s == nil || s.conn == nil {
		return
	}
	s.conn.exec.Options.Settings = p
}

// SetVirtualStatsHook installs the callback that materializes
// pg_stat_activity and pg_stat_statements rows into ephemeral virtual catalog
// tables when a statement is prepared via PrepareVirtualStats.
func (s *Session) SetVirtualStatsHook(fn func(canonical string, col *store.Table) error) {
	if s == nil || s.conn == nil {
		return
	}
	s.conn.virtualStats = fn
}

// PrepareVirtualStats prepares a SQL statement with pg_stat_activity and
// pg_stat_statements enabled as virtual catalog tables. Callers invoke this on
// the cold path after a simple fixed projection did not match, so ordinary
// queries and fast-path projections remain unaffected.
func (s *Session) PrepareVirtualStats(
	ctx context.Context,
	text string,
	parameterTypes []ParamType,
) (*Prepared, error) {
	if s == nil || s.conn == nil || s.conn.db == nil || s.conn.virtualStats == nil {
		return nil, ErrSessionClosed
	}
	prev := s.conn.virtualStatsMode
	s.conn.virtualStatsMode = true
	defer func() { s.conn.virtualStatsMode = prev }()
	return s.prepare(ctx, text, false, parameterTypes)
}

// canonicalVirtualStatTable maps pg_stat_activity and pg_stat_statements
// (unqualified or pg_catalog.-qualified, case-insensitive) to their canonical
// names, or "" otherwise.
func canonicalVirtualStatTable(name string) string {
	rest := name
	if hasPrefixFoldASCII(name, "pg_catalog.") {
		rest = name[len("pg_catalog."):]
	}
	switch {
	case eqFoldASCII(rest, "pg_stat_activity"):
		return "pg_stat_activity"
	case eqFoldASCII(rest, "pg_stat_statements"):
		return "pg_stat_statements"
	default:
		return ""
	}
}

func expandVirtualStatStar(text string, tree *sqlast.SelectStmt) (string, bool) {
	if tree == nil || tree.With != nil || tree.Set != nil ||
		len(tree.From) != 1 || tree.From[0].Kind != sqlast.RelationTable {
		return text, false
	}
	switch canonicalVirtualStatTable(tree.From[0].Name) {
	case "pg_stat_activity":
		return expandVirtualPGStar(text, tree, pgStatActivityColumns)
	case "pg_stat_statements":
		return expandVirtualPGStar(text, tree, pgStatStatementsColumns)
	default:
		return text, false
	}
}
