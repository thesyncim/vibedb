package pgwire

import (
	"time"

	"github.com/thesyncim/vibekit/pgstat"
)

const (
	// DefaultMaxStatementStats bounds the number of distinct normalized SQL
	// fingerprints retained by pg_stat_statements per Server.
	DefaultMaxStatementStats = pgstat.DefaultMaxEntries

	// DisableStatementStats opts out of pg_stat_statements collection when set
	// on Options.MaxStatementStats.
	DisableStatementStats = pgstat.Disabled

	stmtStatsShards = 16
	fnvOffset64     = 14695981039346656037
)

type stmtStatsTable = pgstat.Table
type stmtStatsEntry = pgstat.Entry

type stmtStatsSnapshot struct {
	queryID       int64
	datname       string
	usename       string
	calls         uint64
	totalNanos    uint64
	totalExecTime float64 // milliseconds
	minExecTime   float64 // milliseconds
	maxExecTime   float64 // milliseconds
	meanExecTime  float64 // milliseconds
	rows          int64
	query         string
}

type stmtStatsRegistry struct {
	reg *pgstat.Registry
}

func newStmtStatsRegistry(maxEntries int) *stmtStatsRegistry {
	reg := pgstat.New(maxEntries)
	if reg == nil {
		return nil
	}
	return &stmtStatsRegistry{reg: reg}
}

func (r *stmtStatsRegistry) record(database, user, rawSQL string, dur time.Duration, rows int64) {
	if r == nil || r.reg == nil {
		return
	}
	r.reg.Record(database, user, rawSQL, dur, rows)
}

func (r *stmtStatsRegistry) recordBorrowed(database, user, rawSQL string, dur time.Duration, rows int64) {
	if r == nil || r.reg == nil {
		return
	}
	r.reg.RecordBorrowed(database, user, rawSQL, dur, rows)
}

func (r *stmtStatsRegistry) recordForPrepared(stmt *prepared, database, user string, dur time.Duration, rows int64) {
	r.recordForPreparedShard(stmt, database, user, 0, dur, rows)
}

func (r *stmtStatsRegistry) recordForPreparedShard(stmt *prepared, database, user string, shardIdx uint64, dur time.Duration, rows int64) {
	if r == nil || r.reg == nil || stmt == nil || stmt.sql == "" {
		return
	}
	if tbl := r.reg.CurrentTable(); tbl != nil &&
		stmt.statTable == tbl &&
		stmt.statEntry != nil &&
		stmt.statDB == database &&
		stmt.statUser == user {
		stmt.statEntry.RecordShard(shardIdx, dur, rows)
		return
	}
	tbl, entry := r.reg.RecordShard(database, user, stmt.sql, shardIdx, dur, rows)
	stmt.statTable = tbl
	stmt.statEntry = entry
	stmt.statDB = database
	stmt.statUser = user
}

func (r *stmtStatsRegistry) recordForSharedMeta(meta *sharedWireMeta, database, user string, dur time.Duration, rows int64) {
	if r == nil || r.reg == nil || meta == nil || meta.sql == "" {
		return
	}
	if tbl := r.reg.CurrentTable(); tbl != nil {
		if b := meta.statBind.Load(); b != nil && b.tbl == tbl && b.db == database && b.user == user {
			b.entry.RecordShard(0, dur, rows)
			return
		}
	}
	tbl, entry := r.reg.RecordShard(database, user, meta.sql, 0, dur, rows)
	if tbl != nil && entry != nil {
		meta.statBind.Store(&sharedStatBind{tbl: tbl, entry: entry, db: database, user: user})
	}
}

func (r *stmtStatsRegistry) reset() {
	if r == nil || r.reg == nil {
		return
	}
	r.reg.Reset()
}

func (r *stmtStatsRegistry) snapshot() []stmtStatsSnapshot {
	if r == nil || r.reg == nil {
		return nil
	}
	src := r.reg.Snapshot()
	if len(src) == 0 {
		return nil
	}
	out := make([]stmtStatsSnapshot, len(src))
	for i, s := range src {
		out[i] = stmtStatsSnapshot{
			queryID:       s.QueryID,
			datname:       s.Database,
			usename:       s.User,
			calls:         s.Calls,
			totalNanos:    s.TotalNanos,
			totalExecTime: s.TotalExecTime,
			minExecTime:   s.MinExecTime,
			maxExecTime:   s.MaxExecTime,
			meanExecTime:  s.MeanExecTime,
			rows:          s.Rows,
			query:         s.Query,
		}
	}
	return out
}
