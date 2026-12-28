package ext

import (
	"time"

	"github.com/thesyncim/vibedb/internal/statstatements"
)

const nsPerMS = 1e6

// StatStatementRow mirrors PostgreSQL's pg_stat_statements view schema,
// converting internal nanosecond timings into milliseconds (float64) just like
// PostgreSQL 13+ pg_stat_statements.
type StatStatementRow struct {
	QueryID          int64
	DBName           string
	UserName         string
	Query            string
	Calls            int64
	Errors           int64
	TotalExecTimeMS  float64
	MinExecTimeMS    float64
	MaxExecTimeMS    float64
	MeanExecTimeMS   float64
	StdDevExecTimeMS float64
	Rows             int64
	SharedBlksHit    int64
	SharedBlksRead   int64
	TempBlksWritten  int64
	LastSeenAt       time.Time
}

var pgStatStatementsColumns = []TableColumn{
	{Name: "queryid", Kind: KindInt64},
	{Name: "db_name", Kind: KindText},
	{Name: "user_name", Kind: KindText},
	{Name: "query", Kind: KindText},
	{Name: "calls", Kind: KindInt64},
	{Name: "errors", Kind: KindInt64},
	{Name: "total_exec_time", Kind: KindFloat64},
	{Name: "min_exec_time", Kind: KindFloat64},
	{Name: "max_exec_time", Kind: KindFloat64},
	{Name: "mean_exec_time", Kind: KindFloat64},
	{Name: "stddev_exec_time", Kind: KindFloat64},
	{Name: "rows", Kind: KindInt64},
	{Name: "shared_blks_hit", Kind: KindInt64},
	{Name: "shared_blks_read", Kind: KindInt64},
	{Name: "temp_blks_written", Kind: KindInt64},
}

// StatStatementRows returns a snapshot of live statement statistics bridged
// from m's statstatements.Registry. Returns ErrExtensionNotFound (SQLSTATE
// 42704) when the pg_stat_statements extension is not enabled in m.
func (m *Manager) StatStatementRows(opts statstatements.SnapshotOptions) ([]StatStatementRow, error) {
	if m == nil || !m.IsEnabled("pg_stat_statements") {
		return nil, errNotFound("pg_stat_statements")
	}
	reg := m.StatStatementsRegistry()
	if reg == nil {
		return nil, nil
	}
	return SnapshotStatStatementRows(reg, opts), nil
}

// SnapshotStatStatementRows converts a statstatements.Registry snapshot into
// PostgreSQL pg_stat_statements view rows.
func SnapshotStatStatementRows(reg *statstatements.Registry, opts statstatements.SnapshotOptions) []StatStatementRow {
	if reg == nil {
		return nil
	}
	items := reg.Snapshot(opts)
	rows := make([]StatStatementRow, len(items))
	for i := range items {
		it := &items[i]
		rows[i] = StatStatementRow{
			QueryID:          int64(it.QueryID),
			DBName:           it.DBName,
			UserName:         it.UserName,
			Query:            it.NormalizedQuery,
			Calls:            int64(it.Calls),
			Errors:           int64(it.Errors),
			TotalExecTimeMS:  float64(it.TotalExecTimeNs) / nsPerMS,
			MinExecTimeMS:    float64(it.MinExecTimeNs) / nsPerMS,
			MaxExecTimeMS:    float64(it.MaxExecTimeNs) / nsPerMS,
			MeanExecTimeMS:   it.MeanExecTimeNs / nsPerMS,
			StdDevExecTimeMS: it.StdDevExecTimeNs / nsPerMS,
			Rows:             it.Rows,
			SharedBlksHit:    it.SharedBlksHit,
			SharedBlksRead:   it.SharedBlksRead,
			TempBlksWritten:  it.TempBlksWritten,
			LastSeenAt:       it.LastSeenAt,
		}
	}
	return rows
}

// ResetStatStatements clears m's bound statstatements.Registry when
// pg_stat_statements is enabled.
func (m *Manager) ResetStatStatements() error {
	if m == nil || !m.IsEnabled("pg_stat_statements") {
		return errNotFound("pg_stat_statements")
	}
	if reg := m.StatStatementsRegistry(); reg != nil {
		reg.Reset()
	}
	return nil
}

type boundStatStatementsTable struct {
	manager *Manager
}

func (t *boundStatStatementsTable) Columns() []TableColumn {
	return pgStatStatementsColumns
}

func (t *boundStatStatementsTable) Scan(args []Arg, yield func(row []Arg) bool) error {
	if t.manager == nil {
		return nil
	}
	reg := t.manager.StatStatementsRegistry()
	if reg == nil {
		return nil
	}
	var opts statstatements.SnapshotOptions
	if len(args) >= 1 && args[0].Kind == KindInt64 && args[0].Int64 > 0 {
		opts.Limit = int(args[0].Int64)
	}
	items := reg.Snapshot(opts)
	var row [15]Arg
	for i := range items {
		it := &items[i]
		row[0] = Int64Arg(int64(it.QueryID))
		row[1] = TextArg([]byte(it.DBName))
		row[2] = TextArg([]byte(it.UserName))
		row[3] = TextArg([]byte(it.NormalizedQuery))
		row[4] = Int64Arg(int64(it.Calls))
		row[5] = Int64Arg(int64(it.Errors))
		row[6] = Float64Arg(float64(it.TotalExecTimeNs) / nsPerMS)
		row[7] = Float64Arg(float64(it.MinExecTimeNs) / nsPerMS)
		row[8] = Float64Arg(float64(it.MaxExecTimeNs) / nsPerMS)
		row[9] = Float64Arg(it.MeanExecTimeNs / nsPerMS)
		row[10] = Float64Arg(it.StdDevExecTimeNs / nsPerMS)
		row[11] = Int64Arg(it.Rows)
		row[12] = Int64Arg(it.SharedBlksHit)
		row[13] = Int64Arg(it.SharedBlksRead)
		row[14] = Int64Arg(it.TempBlksWritten)
		if !yield(row[:]) {
			break
		}
	}
	return nil
}

type boundStatStatementsReset struct {
	manager *Manager
}

func (r *boundStatStatementsReset) EvalInto(dst []byte, _ []Arg) ([]byte, Kind, bool, error) {
	if r.manager != nil {
		if reg := r.manager.StatStatementsRegistry(); reg != nil {
			reg.Reset()
		}
	}
	return dst, KindNull, true, nil
}

func registerStatStatements() {
	defaultRegistry.MustRegister(&Extension{
		Name:        "pg_stat_statements",
		Version:     "1.11",
		Comment:     "track planning and execution statistics of all SQL statements executed",
		Schema:      "public",
		Relocatable: true,
		OnEnable: func(m *Manager, _ string) error {
			// Lazily attach a default Registry if the host (embedded driver or
			// cluster gateway) has not already bound its shared Registry.
			if m.StatStatementsRegistry() == nil {
				m.statRegistry.CompareAndSwap(nil, statstatements.NewRegistry(statstatements.DefaultMaxStatements))
			}
			return nil
		},
		ScalarFuncs: []ScalarFuncDef{
			{
				Name:       "pg_stat_statements_reset",
				MinArgs:    0,
				MaxArgs:    0,
				ReturnKind: KindNull,
				Volatility: VolatilityVolatile,
				Func:       &boundStatStatementsReset{},
			},
		},
		TableFuncs: []TableFuncDef{
			{
				Name:    "pg_stat_statements",
				Columns: pgStatStatementsColumns,
				Func:    &boundStatStatementsTable{},
			},
		},
		BindScalar: func(m *Manager, def ScalarFuncDef) ScalarFuncDef {
			if def.Name == "pg_stat_statements_reset" {
				def.Func = &boundStatStatementsReset{manager: m}
			}
			return def
		},
		BindTable: func(m *Manager, def TableFuncDef) TableFuncDef {
			if def.Name == "pg_stat_statements" {
				def.Func = &boundStatStatementsTable{manager: m}
			}
			return def
		},
	})
}
