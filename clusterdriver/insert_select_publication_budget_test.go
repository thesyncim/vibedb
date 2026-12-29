// TODO(test-seam): white-box sql/driver internals referenced in this file:
// insertSelectIntermediateBudget, insertSelectIntermediateResource,
// newInsertSelectIntermediateBudget, runInsertSelectReturning,
// insertSelectStagedRowBytesFor, insertSelectStageAccount,
// pinStatementLocalInsertSelect, validateDocumentWithIntermediateBudget,
// appendDocumentKeyBudgeted, documentShardKey, doc, conn, placementBinding,
// binding.Raw, session.conn, prepared.statement, stagedTxMutation.{key,document}.
package clusterdriver

import (
	"context"
	"errors"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"testing"

	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
)

func TestPlacedInsertSelectCrossShardRefusalPublishesNothing(t *testing.T) {
	for _, transaction := range []bool{false, true} {
		name := "autocommit"
		if transaction {
			name = "transaction"
		}
		t.Run(name, func(t *testing.T) {
			cfg, _, diff := twoShardClusterConfig(t, "stream_target")
			db := openTestCluster(t, cfg)
			for _, statement := range []string{
				`CREATE TABLE stream_source (tenant_id STRING PRIMARY KEY, state STRING)`,
				`CREATE TABLE stream_target (tenant_id STRING PRIMARY KEY, state STRING)`,
			} {
				if _, err := db.Exec(statement); err != nil {
					t.Fatalf("setup %q: %v", statement, err)
				}
			}
			if _, err := db.Exec(`INSERT INTO stream_source VALUES (?), (?)`,
				tenantDoc(diff[0], "left"), tenantDoc(diff[1], "right")); err != nil {
				t.Fatal(err)
			}
			const insert = `INSERT INTO stream_target SELECT * FROM stream_source ORDER BY tenant_id`
			if transaction {
				tx, err := db.Begin()
				if err != nil {
					t.Fatal(err)
				}
				_, err = tx.Exec(insert)
				if !errors.Is(err, ErrCrossShardWrite) {
					_ = tx.Rollback()
					t.Fatalf("transaction cross-shard INSERT SELECT = %v, want ErrCrossShardWrite", err)
				}
				if err := tx.Rollback(); err != nil {
					t.Fatal(err)
				}
			} else if _, err := db.Exec(insert); !errors.Is(err, ErrCrossShardWrite) {
				t.Fatalf("autocommit cross-shard INSERT SELECT = %v, want ErrCrossShardWrite", err)
			}
			var count int
			if err := db.QueryRow(`SELECT count(*) FROM stream_target`).Scan(&count); err != nil {
				t.Fatal(err)
			}
			if count != 0 {
				t.Fatalf("cross-shard refusal published %d rows", count)
			}
		})
	}
}

func assertPublicationTargetCount(
	tb *testing.T,
	session *sqldriver.Session,
	target string,
	want int64,
) {
	tb.Helper()
	prepared := runtimePrepare(tb, session, `SELECT count(*) FROM `+target)
	defer prepared.Close()
	cursor, err := prepared.Query(context.Background(), nil)
	if err != nil {
		tb.Fatal(err)
	}
	if !cursor.Next() {
		tb.Fatal("missing target count")
	}
	got, ok := cursor.Cell(0).Int64()
	if !ok || got != want {
		tb.Fatalf("%s count = %d/%t, want %d", target, got, ok, want)
	}
	if err := cursor.Close(); err != nil {
		tb.Fatal(err)
	}
}

func queryCursorRows(cursor query.Cursor) int {
	rows := 0
	for cursor.Next() {
		rows++
	}
	return rows
}

func appendPublicationDocuments(
	tb testing.TB,
	dst *store.Segment,
	documents ...string,
) *store.Segment {
	tb.Helper()
	if dst == nil {
		dst = &store.Segment{}
	}
	for _, document := range documents {
		if _, err := dst.Append([]byte(document)); err != nil {
			tb.Fatal(err)
		}
	}
	return dst
}
