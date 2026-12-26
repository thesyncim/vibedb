package sql

import (
	"testing"
)

func TestParsePartitionedCreateTable(t *testing.T) {
	tests := []struct {
		name string
		sql  string
		want func(t *testing.T, st *CreateTableStmt)
	}{
		{
			name: "range with columnar and storage options",
			sql: `CREATE TABLE IF NOT EXISTS events (
				id BIGINT PRIMARY KEY,
				ts TIMESTAMPTZ NOT NULL,
				service TEXT,
				body TEXT
			) USING columnar PARTITION BY RANGE (ts) WITH (
				retention = '7d',
				partition_interval = '1d',
				cluster_by = 'service,ts',
				skip_columns = 'ts,service,body'
			)`,
			want: func(t *testing.T, ct *CreateTableStmt) {
				if !ct.IfNotExists {
					t.Fatal("expected IfNotExists")
				}
				if ct.Table != "events" {
					t.Fatalf("table = %q, want events", ct.Table)
				}
				if ct.AccessMethod != "columnar" {
					t.Fatalf("access method = %q, want columnar", ct.AccessMethod)
				}
				if ct.PartitionBy == nil || ct.PartitionBy.Strategy != "RANGE" {
					t.Fatalf("unexpected PartitionBy: %+v", ct.PartitionBy)
				}
				if got := ct.PartitionBy.Column.Spec(); got != "ts" {
					t.Fatalf("partition key = %q, want ts", got)
				}
				if len(ct.StorageOptions) != 4 {
					t.Fatalf("storage options len = %d, want 4: %+v", len(ct.StorageOptions), ct.StorageOptions)
				}
				opts := map[string]string{}
				for _, o := range ct.StorageOptions {
					opts[o.Name] = o.Value
				}
				if opts["retention"] != "7d" || opts["partition_interval"] != "1d" ||
					opts["cluster_by"] != "service,ts" || opts["skip_columns"] != "ts,service,body" {
					t.Fatalf("unexpected storage options: %+v", opts)
				}
			},
		},
		{
			name: "partition by before using and with",
			sql:  `CREATE TABLE metrics (id BIGINT PRIMARY KEY, ts BIGINT) PARTITION BY RANGE (ts) WITH (retention = '6h', partition_interval = '1h') USING row`,
			want: func(t *testing.T, ct *CreateTableStmt) {
				if ct.AccessMethod != "row" {
					t.Fatalf("access method = %q, want row", ct.AccessMethod)
				}
				if ct.PartitionBy == nil || ct.PartitionBy.Column.Spec() != "ts" {
					t.Fatalf("unexpected PartitionBy: %+v", ct.PartitionBy)
				}
				if len(ct.StorageOptions) != 2 {
					t.Fatalf("expected 2 storage options, got %d", len(ct.StorageOptions))
				}
			},
		},
		{
			name: "child partition integer range",
			sql:  `CREATE TABLE IF NOT EXISTS logs_p0 PARTITION OF logs FOR VALUES FROM (100) TO (200)`,
			want: func(t *testing.T, ct *CreateTableStmt) {
				if !ct.IfNotExists || ct.Table != "logs_p0" {
					t.Fatalf("unexpected child header: %+v", ct)
				}
				po := ct.PartitionOf
				if po == nil || po.Parent != "logs" || po.Default {
					t.Fatalf("unexpected PartitionOf: %+v", po)
				}
				if po.From.Kind != PartitionBoundValue || po.From.Value.Text != "100" {
					t.Fatalf("unexpected From bound: %+v", po.From)
				}
				if po.To.Kind != PartitionBoundValue || po.To.Value.Text != "200" {
					t.Fatalf("unexpected To bound: %+v", po.To)
				}
			},
		},
		{
			name: "child partition minvalue to maxvalue",
			sql:  `CREATE TABLE logs_all PARTITION OF logs FOR VALUES FROM (MINVALUE) TO (MAXVALUE)`,
			want: func(t *testing.T, ct *CreateTableStmt) {
				po := ct.PartitionOf
				if po == nil || po.From.Kind != PartitionBoundMinValue || po.To.Kind != PartitionBoundMaxValue {
					t.Fatalf("unexpected unbounded PartitionOf: %+v", po)
				}
			},
		},
		{
			name: "child partition negative integer",
			sql:  `CREATE TABLE logs_neg PARTITION OF logs FOR VALUES FROM (-200) TO (-100)`,
			want: func(t *testing.T, ct *CreateTableStmt) {
				po := ct.PartitionOf
				if po == nil || po.From.Value.Text != "-200" || po.To.Value.Text != "-100" {
					t.Fatalf("unexpected negative bounds: %+v", po)
				}
			},
		},
		{
			name: "child partition timestamp literal with cast",
			sql:  `CREATE TABLE events_2026_01 PARTITION OF events FOR VALUES FROM ('2026-01-01T00:00:00Z'::timestamptz) TO (TIMESTAMPTZ '2026-01-02T00:00:00Z')`,
			want: func(t *testing.T, ct *CreateTableStmt) {
				po := ct.PartitionOf
				if po == nil || po.From.Value.Text != "2026-01-01T00:00:00Z" || po.To.Value.Text != "2026-01-02T00:00:00Z" {
					t.Fatalf("unexpected timestamp bounds: %+v", po)
				}
			},
		},
		{
			name: "child partition default",
			sql:  `CREATE TABLE events_default PARTITION OF events FOR VALUES DEFAULT`,
			want: func(t *testing.T, ct *CreateTableStmt) {
				po := ct.PartitionOf
				if po == nil || po.Parent != "events" || !po.Default {
					t.Fatalf("unexpected default PartitionOf: %+v", po)
				}
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			st, err := ParseStatement(tc.sql)
			if err != nil {
				t.Fatalf("ParseStatement failed: %v", err)
			}
			if st.Kind != KindCreateTable || st.CreateTable == nil {
				t.Fatalf("expected KindCreateTable, got %v", st.Kind)
			}
			tc.want(t, st.CreateTable)
		})
	}
}

func TestParsePartitionAlterTable(t *testing.T) {
	tests := []struct {
		name string
		sql  string
		want func(t *testing.T, alt *AlterTableStmt)
	}{
		{
			name: "attach partition range",
			sql:  `ALTER TABLE logs ATTACH PARTITION logs_p1 FOR VALUES FROM (200) TO (300)`,
			want: func(t *testing.T, alt *AlterTableStmt) {
				if alt.Action != AlterAttachPartition || alt.Table != "logs" || alt.PartitionChild != "logs_p1" {
					t.Fatalf("unexpected alter: %+v", alt)
				}
				if alt.PartitionBound == nil || alt.PartitionBound.From.Value.Text != "200" || alt.PartitionBound.To.Value.Text != "300" {
					t.Fatalf("unexpected bound: %+v", alt.PartitionBound)
				}
			},
		},
		{
			name: "attach partition default",
			sql:  `ALTER TABLE logs ATTACH PARTITION logs_def FOR VALUES DEFAULT`,
			want: func(t *testing.T, alt *AlterTableStmt) {
				if alt.Action != AlterAttachPartition || alt.PartitionBound == nil || !alt.PartitionBound.Default {
					t.Fatalf("unexpected alter default: %+v", alt)
				}
			},
		},
		{
			name: "detach partition",
			sql:  `ALTER TABLE logs DETACH PARTITION logs_p1`,
			want: func(t *testing.T, alt *AlterTableStmt) {
				if alt.Action != AlterDetachPartition || alt.Table != "logs" || alt.PartitionChild != "logs_p1" {
					t.Fatalf("unexpected detach: %+v", alt)
				}
			},
		},
		{
			name: "detach partition concurrently",
			sql:  `ALTER TABLE logs DETACH PARTITION logs_p1 CONCURRENTLY`,
			want: func(t *testing.T, alt *AlterTableStmt) {
				if alt.Action != AlterDetachPartition || alt.PartitionChild != "logs_p1" {
					t.Fatalf("unexpected detach concurrently: %+v", alt)
				}
			},
		},
		{
			name: "expire partitions default retention",
			sql:  `ALTER TABLE logs EXPIRE PARTITIONS`,
			want: func(t *testing.T, alt *AlterTableStmt) {
				if alt.Action != AlterExpirePartitions || alt.ExpireBefore != nil {
					t.Fatalf("unexpected expire: %+v", alt)
				}
			},
		},
		{
			name: "expire partitions before literal",
			sql:  `ALTER TABLE logs EXPIRE PARTITIONS BEFORE '2026-01-10T00:00:00Z'`,
			want: func(t *testing.T, alt *AlterTableStmt) {
				if alt.Action != AlterExpirePartitions || alt.ExpireBefore == nil || alt.ExpireBefore.Text != "2026-01-10T00:00:00Z" {
					t.Fatalf("unexpected expire before: %+v", alt)
				}
			},
		},
		{
			name: "expire partitions before now minus interval",
			sql:  `ALTER TABLE logs EXPIRE PARTITIONS BEFORE NOW() - INTERVAL '7d'`,
			want: func(t *testing.T, alt *AlterTableStmt) {
				if alt.Action != AlterExpirePartitions || alt.ExpireBefore == nil || alt.ExpireBefore.Text != "NOW()-7d" {
					t.Fatalf("unexpected expire before now: %+v", alt)
				}
			},
		},
		{
			name: "alter table seal",
			sql:  `ALTER TABLE logs SEAL`,
			want: func(t *testing.T, alt *AlterTableStmt) {
				if alt.Action != AlterSeal || alt.Table != "logs" {
					t.Fatalf("unexpected seal: %+v", alt)
				}
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			st, err := ParseStatement(tc.sql)
			if err != nil {
				t.Fatalf("ParseStatement failed: %v", err)
			}
			if st.Kind != KindAlterTable || st.AlterTable == nil {
				t.Fatalf("expected KindAlterTable, got %v", st.Kind)
			}
			tc.want(t, st.AlterTable)
		})
	}
}

func TestParsePartitionErrors(t *testing.T) {
	bad := []string{
		`CREATE TABLE t (id BIGINT PRIMARY KEY, ts BIGINT) PARTITION BY HASH (ts)`,
		`CREATE TABLE t (id BIGINT PRIMARY KEY, ts BIGINT, k TEXT) PARTITION BY RANGE (ts, k)`,
		`CREATE TABLE t (id BIGINT PRIMARY KEY, ts BIGINT) PARTITION BY RANGE (missing)`,
		`CREATE TABLE t (id BIGINT PRIMARY KEY, tags ARRAY) PARTITION BY RANGE (tags)`,
		`CREATE TABLE t (id BIGINT PRIMARY KEY, ts BIGINT) PARTITION BY RANGE (ts) PARTITION BY RANGE (ts)`,
		`CREATE TABLE t (id BIGINT PRIMARY KEY, ts BIGINT) WITH (retention = '1d') WITH (retention = '2d')`,
		`CREATE TABLE c PARTITION OF p FOR VALUES FROM (MAXVALUE) TO (10)`,
		`CREATE TABLE c PARTITION OF p FOR VALUES FROM (1) TO (MINVALUE)`,
		`CREATE TABLE c PARTITION OF p FOR VALUES FROM (1) TO (10) PARTITION BY RANGE (ts)`,
	}
	for _, sqlText := range bad {
		if _, err := ParseStatement(sqlText); err == nil {
			t.Errorf("expected parse error for %q, got nil", sqlText)
		}
	}
}
