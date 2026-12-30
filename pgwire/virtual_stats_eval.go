package pgwire

import (
	"context"
	"encoding/binary"
	"math"
	"strconv"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson"
)

// BackendSessionSettingsSetter is optionally implemented by a BackendSession
// that forwards current_setting() and set_config() calls inside arbitrary SQL
// expressions to pgwire's session parameter registry.
type BackendSessionSettingsSetter interface {
	SetSettingProvider(query.SessionSettingProvider)
}

// BackendVirtualStatsPreparer is optionally implemented by a BackendSession
// that can materialize pg_stat_activity and pg_stat_statements as virtual
// catalog tables for arbitrary SQL queries.
type BackendVirtualStatsPreparer interface {
	SetVirtualStatsHook(func(canonical string, col *store.Table) error)
	PrepareVirtualStats(ctx context.Context, text string, parameterTypes []sqldriver.ParamType) (*sqldriver.Prepared, error)
}

func (s *session) attachSessionEvalHooks() {
	if s == nil || s.sql == nil {
		return
	}
	if setter, ok := s.sql.(BackendSessionSettingsSetter); ok {
		setter.SetSettingProvider(&sessionSettingAdapter{s: s})
	}
	if vs, ok := s.sql.(BackendVirtualStatsPreparer); ok {
		vs.SetVirtualStatsHook(s.populateVirtualStats)
	}
}

func (s *session) hasSettingHook() bool {
	if s == nil || s.sql == nil {
		return false
	}
	_, ok := s.sql.(BackendSessionSettingsSetter)
	return ok
}

func (s *session) hasVirtualStatsHook() bool {
	if s == nil || s.sql == nil {
		return false
	}
	_, ok := s.sql.(BackendVirtualStatsPreparer)
	return ok
}

func (s *session) prepareVirtualStats(
	ctx context.Context,
	lowered string,
	parameterTypes []sqldriver.ParamType,
) (BackendStatement, error) {
	vs, ok := s.sql.(BackendVirtualStatsPreparer)
	if !ok {
		return nil, newError(sqlstateUndefinedTable, "relation does not exist")
	}
	stmt, err := vs.PrepareVirtualStats(ctx, lowered, parameterTypes)
	if err != nil {
		return nil, err
	}
	return &embeddedStatement{stmt}, nil
}

// hasVirtualStatRef reports whether lowered references pg_stat_activity or
// pg_stat_statements (qualified with pg_catalog. or unqualified) as a table
// relation anywhere in the statement AST (including joins, CTEs, and
// subqueries).
func hasVirtualStatRef(lowered string) bool {
	if !containsFoldASCII(lowered, "pg_stat_activity") &&
		!containsFoldASCII(lowered, "pg_stat_statements") {
		return false
	}
	tree, err := sqlast.ParseStatement(lowered)
	if err != nil || tree == nil {
		return false
	}
	found := false
	_ = sqlast.WalkStatementSelects(tree, func(sel *sqlast.SelectStmt) error {
		if found {
			return nil
		}
		for i := range sel.From {
			if sel.From[i].Kind == sqlast.RelationTable && isVirtualStatRelName(sel.From[i].Name) {
				found = true
				return nil
			}
		}
		return nil
	})
	return found
}

func isVirtualStatRelName(name string) bool {
	rest := name
	if hasPrefixFoldASCIIUpper(name, "PG_CATALOG.") {
		rest = name[len("pg_catalog."):]
	}
	return eqFoldASCIIUpper(rest, "PG_STAT_ACTIVITY") || eqFoldASCIIUpper(rest, "PG_STAT_STATEMENTS")
}

func (s *session) populateVirtualStats(canonical string, col *store.Table) error {
	if s == nil || s.server == nil {
		return nil
	}
	var keyBuf [8]byte
	var buf []byte
	switch canonical {
	case "pg_stat_activity":
		snaps := s.server.activitySnapshot()
		for i, a := range snaps {
			buf = buf[:0]
			buf = append(buf, `{"pid":`...)
			buf = strconv.AppendInt(buf, int64(a.pid), 10)
			buf = append(buf, `,"datname":`...)
			buf = vibejson.AppendString(buf, a.datname)
			buf = append(buf, `,"usename":`...)
			buf = vibejson.AppendString(buf, a.usename)
			buf = append(buf, `,"application_name":`...)
			buf = vibejson.AppendString(buf, a.appName)
			buf = append(buf, `,"client_addr":`...)
			buf = vibejson.AppendString(buf, a.clientAddr)
			buf = append(buf, `,"backend_start":`...)
			buf = vibejson.AppendString(buf, a.backendStart)
			buf = append(buf, `,"state":`...)
			buf = vibejson.AppendString(buf, a.state)
			buf = append(buf, `,"query":`...)
			buf = vibejson.AppendString(buf, a.query)
			buf = append(buf, '}')
			binary.BigEndian.PutUint64(keyBuf[:], uint64(i+1))
			if _, err := col.Put(keyBuf[:], buf); err != nil {
				return err
			}
		}
	case "pg_stat_statements":
		snaps := s.server.statementStatsSnapshot()
		for i, st := range snaps {
			buf = buf[:0]
			buf = append(buf, `{"queryid":`...)
			buf = strconv.AppendInt(buf, st.queryID, 10)
			buf = append(buf, `,"datname":`...)
			buf = vibejson.AppendString(buf, st.datname)
			buf = append(buf, `,"usename":`...)
			buf = vibejson.AppendString(buf, st.usename)
			buf = append(buf, `,"calls":`...)
			buf = strconv.AppendUint(buf, st.calls, 10)
			buf = append(buf, `,"total_exec_time":`...)
			buf = appendStatFloat(buf, st.totalExecTime)
			buf = append(buf, `,"min_exec_time":`...)
			buf = appendStatFloat(buf, st.minExecTime)
			buf = append(buf, `,"max_exec_time":`...)
			buf = appendStatFloat(buf, st.maxExecTime)
			buf = append(buf, `,"mean_exec_time":`...)
			buf = appendStatFloat(buf, st.meanExecTime)
			buf = append(buf, `,"rows":`...)
			buf = strconv.AppendInt(buf, st.rows, 10)
			buf = append(buf, `,"query":`...)
			buf = vibejson.AppendString(buf, st.query)
			buf = append(buf, '}')
			binary.BigEndian.PutUint64(keyBuf[:], uint64(i+1))
			if _, err := col.Put(keyBuf[:], buf); err != nil {
				return err
			}
		}
	}
	return nil
}

func appendStatFloat(buf []byte, v float64) []byte {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		v = 0
	}
	return strconv.AppendFloat(buf, v, 'f', 3, 64)
}
