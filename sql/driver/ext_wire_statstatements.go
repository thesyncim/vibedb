package driver

import (
	ext "github.com/thesyncim/vibedb-ext"
	"github.com/thesyncim/vibedb/internal/statstatements"
)

type statStatementsAdapter struct {
	reg *statstatements.Registry
}

func (a statStatementsAdapter) Snapshot(opts ext.StatSnapshotOptions) []ext.StatStatementEntry {
	rows := a.reg.Snapshot(statstatements.SnapshotOptions{
		SortBy:   statstatements.SortOrder(opts.SortBy),
		Limit:    opts.Limit,
		DBName:   opts.DBName,
		UserName: opts.UserName,
	})
	if len(rows) == 0 {
		return nil
	}
	out := make([]ext.StatStatementEntry, len(rows))
	for i, r := range rows {
		out[i] = ext.StatStatementEntry{
			QueryID:          r.QueryID,
			DBName:           r.DBName,
			UserName:         r.UserName,
			NormalizedQuery:  r.NormalizedQuery,
			Calls:            r.Calls,
			Errors:           r.Errors,
			TotalExecTimeNs:  uint64(max(r.TotalExecTimeNs, 0)),
			MinExecTimeNs:    uint64(max(r.MinExecTimeNs, 0)),
			MaxExecTimeNs:    uint64(max(r.MaxExecTimeNs, 0)),
			MeanExecTimeNs:   r.MeanExecTimeNs,
			StdDevExecTimeNs: r.StdDevExecTimeNs,
			Rows:             r.Rows,
			SharedBlksHit:    r.SharedBlksHit,
			SharedBlksRead:   r.SharedBlksRead,
			TempBlksWritten:  r.TempBlksWritten,
			LastSeenAt:       r.LastSeenAt,
		}
	}
	return out
}

func (a statStatementsAdapter) Reset() {
	a.reg.Reset()
}

func init() {
	ext.SetStatStatementsFactory(func() ext.StatStatementsProvider {
		return statStatementsAdapter{reg: statstatements.NewRegistry(statstatements.DefaultMaxStatements)}
	})
}
