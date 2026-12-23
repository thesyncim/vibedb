package driver

import (
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
)

func setupPGFTSBenchDB(b *testing.B, indexed bool, createAfterInsert bool) (*sql.DB, int) {
	b.Helper()
	dir := b.TempDir()
	dbPath := filepath.Join(dir, "pgfts_bench.vdb")
	db, err := sql.Open("vibedb", dbPath)
	if err != nil {
		b.Fatalf("open db: %v", err)
	}
	b.Cleanup(func() { _ = db.Close() })

	const numRows = 2000
	createTable := `CREATE TABLE docs (
		id BIGINT PRIMARY KEY,
		title TEXT NOT NULL,
		body TEXT NOT NULL,
		tsv TSVECTOR NOT NULL
	)`
	if _, err := db.Exec(createTable); err != nil {
		b.Fatalf("create table: %v", err)
	}
	if indexed && !createAfterInsert {
		if _, err := db.Exec(`CREATE INDEX idx_docs_tsv ON docs USING gin (tsv)`); err != nil {
			b.Fatalf("create index: %v", err)
		}
	}

	tx, err := db.Begin()
	if err != nil {
		b.Fatalf("begin: %v", err)
	}
	var want int
	var sb strings.Builder
	for batchStart := 0; batchStart < numRows; batchStart += 50 {
		sb.Reset()
		sb.WriteString(`INSERT INTO docs (id, title, body, tsv) VALUES `)
		batchEnd := min(batchStart+50, numRows)
		for i := batchStart; i < batchEnd; i++ {
			if i > batchStart {
				sb.WriteByte(',')
			}
			var title, body string
			switch {
			case i%40 == 0:
				title = fmt.Sprintf("Distributed Consensus %d", i)
				body = "raft consensus log replication quorum leader election storage durability"
				want++
			case i%10 == 0:
				title = fmt.Sprintf("Consensus Protocol %d", i)
				body = "paxos consensus state machine replication checkpoint snapshot"
			case i%7 == 0:
				title = fmt.Sprintf("Raft Storage %d", i)
				body = "raft log compaction wal group commit fsync latency"
			default:
				title = fmt.Sprintf("Query Engine %d", i)
				body = "columnar scan vectorization predicate pushdown hash join aggregation sort"
			}
			fmt.Fprintf(&sb, "(%d, '%s', '%s', to_tsvector('english', '%s %s'))", i, title, body, title, body)
		}
		if _, err := tx.Exec(sb.String()); err != nil {
			_ = tx.Rollback()
			b.Fatalf("insert batch %d: %v", batchStart, err)
		}
	}
	if err := tx.Commit(); err != nil {
		b.Fatalf("commit: %v", err)
	}
	if indexed && createAfterInsert {
		if _, err := db.Exec(`CREATE INDEX idx_docs_tsv ON docs USING gin (tsv)`); err != nil {
			b.Fatalf("create index: %v", err)
		}
	}
	return db, want
}

func BenchmarkPGFTSLive(b *testing.B) {
	cases := []struct {
		name              string
		indexed           bool
		createAfterInsert bool
		query             string
		isCount           bool
	}{
		{
			name:              "indexed_after_count",
			indexed:           true,
			createAfterInsert: true,
			query:             `SELECT COUNT(*) FROM docs WHERE tsv @@ to_tsquery('english', 'consensus & raft')`,
			isCount:           true,
		},
		{
			name:              "indexed_before_count",
			indexed:           true,
			createAfterInsert: false,
			query:             `SELECT COUNT(*) FROM docs WHERE tsv @@ to_tsquery('english', 'consensus & raft')`,
			isCount:           true,
		},
		{
			name:              "indexed_after_select",
			indexed:           true,
			createAfterInsert: true,
			query:             `SELECT id, title FROM docs WHERE tsv @@ to_tsquery('english', 'consensus & raft')`,
			isCount:           false,
		},
		{
			name:              "unindexed_count",
			indexed:           false,
			createAfterInsert: false,
			query:             `SELECT COUNT(*) FROM docs WHERE tsv @@ to_tsquery('english', 'consensus & raft')`,
			isCount:           true,
		},
		{
			name:              "unindexed_select",
			indexed:           false,
			createAfterInsert: false,
			query:             `SELECT id, title FROM docs WHERE tsv @@ to_tsquery('english', 'consensus & raft')`,
			isCount:           false,
		},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			db, want := setupPGFTSBenchDB(b, tc.indexed, tc.createAfterInsert)
			stmt, err := db.Prepare(tc.query)
			if err != nil {
				b.Fatalf("prepare: %v", err)
			}
			defer stmt.Close()

			// Warmup and correctness check.
			if tc.isCount {
				var got int
				if err := stmt.QueryRow().Scan(&got); err != nil {
					b.Fatalf("warmup count: %v", err)
				}
				if got != want {
					b.Fatalf("count=%d want=%d", got, want)
				}
			} else {
				rows, err := stmt.Query()
				if err != nil {
					b.Fatalf("warmup query: %v", err)
				}
				n := 0
				var id int64
				var title string
				for rows.Next() {
					if err := rows.Scan(&id, &title); err != nil {
						rows.Close()
						b.Fatalf("scan: %v", err)
					}
					n++
				}
				if err := rows.Err(); err != nil {
					rows.Close()
					b.Fatalf("rows err: %v", err)
				}
				rows.Close()
				if n != want {
					b.Fatalf("rows=%d want=%d", n, want)
				}
			}

			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if tc.isCount {
					var got int
					if err := stmt.QueryRow().Scan(&got); err != nil {
						b.Fatalf("count: %v", err)
					}
					if got != want {
						b.Fatalf("count=%d want=%d", got, want)
					}
				} else {
					rows, err := stmt.Query()
					if err != nil {
						b.Fatalf("query: %v", err)
					}
					n := 0
					var id int64
					var title string
					for rows.Next() {
						if err := rows.Scan(&id, &title); err != nil {
							rows.Close()
							b.Fatalf("scan: %v", err)
						}
						n++
					}
					rows.Close()
					if n != want {
						b.Fatalf("rows=%d want=%d", n, want)
					}
				}
			}
		})
	}
}
