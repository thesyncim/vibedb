// Run with go run ./examples/extensions.
package main

import (
	"database/sql"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"sync"

	ext "github.com/thesyncim/vibedb-ext"
	"github.com/thesyncim/vibedb-ext/examples"
	"github.com/thesyncim/vibedb-ext/plan"
	_ "github.com/thesyncim/vibedb/sql/driver"
)

// Score keeps the ranking rule independent of SQL, vector layout and storage.
type Score float64

func installRank(db *sql.DB, similarityWeight Score) error {
	rule, err := plan.Binary(func(sim, fresh plan.Value[Score]) plan.Value[Score] {
		return sim.Mul(sim.Const(similarityWeight)).Add(fresh.Mul(fresh.Const(1 - similarityWeight)))
	})
	if err != nil {
		return err
	}
	return install(db, "rank_story", rule)
}

func install(db *sql.DB, name string, p *plan.Program) error {
	ddl, err := p.SQL(name, true)
	if err != nil {
		return err
	}
	_, err = db.Exec(ddl)
	return err
}

// The host chooses which trusted code to link and register, once.
var register = sync.OnceValue(func() error {
	for _, e := range []*ext.Extension{examples.Ranking(), examples.PIIGuard()} {
		if err := ext.DefaultRegistry().Register(e); err != nil {
			return err
		}
	}
	return nil
})

func run(out io.Writer) error {
	if err := register(); err != nil {
		return err
	}
	dir, err := os.MkdirTemp("", "vibedb-stories-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	db, err := sql.Open("vibedb", filepath.Join(dir, "stories.vdb"))
	if err != nil {
		return err
	}
	defer db.Close()
	for _, stmt := range []string{
		"CREATE EXTENSION \"smart-ranker\"",
		"CREATE EXTENSION \"pii-guard\"",
		"CREATE TABLE stories (id INTEGER PRIMARY KEY, title TEXT, embedding TEXT, age_days DOUBLE, author TEXT)",
		"INSERT INTO stories VALUES (1,'Atlas','[1,0]',60,'ada@example.com'), (2,'Nova','[3,4]',0,'nico@example.com')",
		"CREATE TABLE readers (id INTEGER PRIMARY KEY)",
		"CREATE TABLE likes (id INTEGER PRIMARY KEY, src INTEGER NOT NULL REFERENCES readers(id), dst INTEGER NOT NULL REFERENCES readers(id))",
		"CREATE INDEX by_source ON likes(src)",
		"CREATE INDEX by_target ON likes(dst)",
		"INSERT INTO readers VALUES (1),(2),(3),(4)",
		"INSERT INTO likes VALUES (1,3,1),(2,3,2),(3,3,2),(4,4,1)",
		"CREATE PROPERTY GRAPH social VERTEX TABLES (readers) EDGE TABLES (likes SOURCE KEY (src) REFERENCES readers DESTINATION KEY (dst) REFERENCES readers)",
	} {
		if _, err := db.Exec(stmt); err != nil {
			return fmt.Errorf("%s: %w", stmt, err)
		}
	}
	if err := installRank(db, 0.8); err != nil {
		return err
	}
	// Keep the prepared query through a scoring policy change.
	ranking, err := db.Prepare("SELECT title, rank_story(cosine_sim(embedding, '[1,0]'), recency_decay(age_days)) AS score, redact_pii(author) FROM stories ORDER BY score DESC")
	if err != nil {
		return err
	}
	defer ranking.Close()
	show := func(label string) error {
		rows, err := ranking.Query()
		if err != nil {
			return err
		}
		defer rows.Close()
		fmt.Fprintln(out, label)
		for rows.Next() {
			var title, author string
			var score float64
			if err := rows.Scan(&title, &score, &author); err != nil {
				return err
			}
			fmt.Fprintf(out, "  %-5s  %.3f  %s\n", title, score, author)
		}
		return rows.Err()
	}
	if err := show("Discovery feed   80% similarity"); err != nil {
		return err
	}
	if err := installRank(db, 0.2); err != nil {
		return err
	}
	if err := show("Breaking news    80% freshness"); err != nil {
		return err
	}

	// Parallel likes count once. Uncommitted rows belong only to this transaction.
	common, err := plan.CommonFollowers("social")
	if err != nil {
		return err
	}
	if err := install(db, "shared_readers", common); err != nil {
		return err
	}
	const overlap = "SELECT shared_readers(1,2)"
	var before, during, after int64
	if err := db.QueryRow(overlap).Scan(&before); err != nil {
		return err
	}
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.Exec("INSERT INTO likes VALUES (5,4,2)"); err != nil {
		return err
	}
	if err := tx.QueryRow(overlap).Scan(&during); err != nil {
		return err
	}
	if err := tx.Rollback(); err != nil {
		return err
	}
	if err := db.QueryRow(overlap).Scan(&after); err != nil {
		return err
	}
	_, err = fmt.Fprintf(out, "Shared readers   %d committed  →  %d in transaction  →  %d after rollback\n", before, during, after)
	return err
}

func main() {
	if err := run(os.Stdout); err != nil {
		log.Fatal(err)
	}
}
