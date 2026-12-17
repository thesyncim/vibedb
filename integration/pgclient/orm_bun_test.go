package pgclient_test

import (
	"context"
	"database/sql"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/sql/driver"
	"github.com/uptrace/bun"
	"github.com/uptrace/bun/dialect/pgdialect"
	"github.com/uptrace/bun/driver/pgdriver"
)

type bunBook struct {
	bun.BaseModel `bun:"table:bun_books,alias:b"`
	ID            int64  `bun:"id,pk,autoincrement"`
	Title         string `bun:"title,notnull"`
	Rating        *int64 `bun:"rating"`
}

type bunPage struct {
	bun.BaseModel `bun:"table:bun_pages,alias:p"`
	ID            int64             `bun:"id,pk,autoincrement"`
	BookID        int64             `bun:"book_id,notnull"`
	CreatedAt     time.Time         `bun:"created_at,notnull"`
	Published     bool              `bun:"published,notnull"`
	Content       string            `bun:"content,notnull"`
	Meta          map[string]string `bun:"meta,type:jsonb"`
	DeletedAt     time.Time         `bun:"deleted_at,soft_delete,nullzero"`
	Book          *bunBook          `bun:"rel:belongs-to,join:book_id=id"`
}

func bunFilePool(t testing.TB) *sql.DB {
	t.Helper()
	pool, err := driver.OpenPool(filepath.Join(t.TempDir(), "bun.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	return pool
}

func bunWirePool(dsn string) *sql.DB {
	return sql.OpenDB(pgdriver.NewConnector(
		pgdriver.WithDSN(dsn),
		pgdriver.WithConnParams(map[string]any{"vibedb.typed_results": "on"}),
	))
}

func openBun(t testing.TB, pool *sql.DB) *bun.DB {
	t.Helper()
	db := bun.NewDB(pool, pgdialect.New())
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("close Bun: %v", err)
		}
	})
	if err := db.PingContext(t.Context()); err != nil {
		t.Fatal(err)
	}
	return db
}

func TestBun(t *testing.T) {
	t.Run("Memory", func(t *testing.T) {
		exerciseBun(t, openBun(t, driver.OpenMemory()))
	})
	t.Run("File", func(t *testing.T) {
		exerciseBun(t, openBun(t, bunFilePool(t)))
	})
	runORMAgainstEndpoints(t, "bun", func(t *testing.T, ep *ormEndpoint) {
		exerciseBun(t, openBun(t, bunWirePool(ep.dsn)))
	})
}

func exerciseBun(t *testing.T, db *bun.DB) {
	ctx := t.Context()
	book := bunBook{Title: "O'Reilly?"}
	if _, err := db.NewCreateTable().Model(&book).Exec(ctx); err != nil {
		t.Fatalf("create books: %v", err)
	}
	if _, err := db.NewInsert().Model(&book).Exec(ctx); err != nil || book.ID <= 0 {
		t.Fatalf("insert returned ID %d, err %v", book.ID, err)
	}
	var found bunBook
	selectBook := db.NewSelect().Model(&found).Where("b.id = ?", book.ID)
	if err := selectBook.Scan(ctx); err != nil || found != book {
		t.Fatalf("select returned %+v, want %+v, err %v", found, book, err)
	}

	// Reuse a real prepared statement across rollback and commit. Bun itself
	// interpolates the ? parameters in the model queries above.
	stmt, err := db.DB.PrepareContext(ctx, "SELECT title FROM bun_books WHERE id = $1")
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Close()
	book.Title = "edited"
	rollback := errors.New("roll back this edit")
	for _, tc := range []struct {
		stop  error
		title string
	}{{rollback, found.Title}, {nil, book.Title}} {
		err := db.RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
			if _, err := tx.NewUpdate().Model(&book).Column("title").WherePK().Exec(ctx); err != nil {
				return err
			}
			return tc.stop
		})
		if !errors.Is(err, tc.stop) {
			t.Fatalf("transaction returned %v, want %v", err, tc.stop)
		}
		var title string
		if err := stmt.QueryRowContext(ctx, book.ID).Scan(&title); err != nil || title != tc.title {
			t.Fatalf("prepared lookup returned %q, want %q, err %v", title, tc.title, err)
		}
	}

	book.Title = "revised"
	rating := int64(4)
	book.Rating = &rating
	if _, err := db.NewInsert().Model(&book).On("CONFLICT (id) DO UPDATE").Exec(ctx); err != nil {
		t.Fatalf("upsert: %v", err)
	}
	exerciseBunRelations(t, db, book)

	if _, err := db.NewDelete().Model(&book).WherePK().Exec(ctx); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if err := selectBook.Scan(ctx); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("select after delete returned %v, want sql.ErrNoRows", err)
	}
}

func exerciseBunRelations(t *testing.T, db *bun.DB, book bunBook) {
	ctx := t.Context()
	if _, err := db.NewCreateTable().Model((*bunPage)(nil)).Exec(ctx); err != nil {
		t.Fatalf("create pages: %v", err)
	}
	created := time.Date(2026, 1, 19, 14, 30, 17, 456000000, time.UTC)
	pages := []bunPage{
		{BookID: book.ID, Content: "first", Meta: map[string]string{"label": "true"}, CreatedAt: created, Published: true},
		{BookID: book.ID, Content: "null", CreatedAt: created.Add(time.Minute)},
	}
	if _, err := db.NewInsert().Model(&pages).Exec(ctx); err != nil {
		t.Fatalf("batch insert: %v", err)
	}
	if pages[0].ID <= 0 || pages[1].ID <= pages[0].ID {
		t.Fatalf("batch insert returned IDs %d, %d", pages[0].ID, pages[1].ID)
	}
	filter, err := db.DB.PrepareContext(ctx, "SELECT id FROM bun_pages WHERE meta->>'label' = $1")
	if err != nil {
		t.Fatal(err)
	}
	defer filter.Close()
	var matched int64
	if err := filter.QueryRowContext(ctx, "true").Scan(&matched); err != nil || matched != pages[0].ID {
		t.Fatalf("prepared JSONB filter got %d, want %d, err %v", matched, pages[0].ID, err)
	}
	var got []bunPage
	if err := db.NewSelect().Model(&got).Relation("Book").Order("p.id ASC").Scan(ctx); err != nil {
		t.Fatalf("join pages to books: %v", err)
	}
	if len(got) != len(pages) {
		t.Fatalf("page count %d want %d", len(got), len(pages))
	}
	for i, page := range got {
		want := pages[i]
		if page.ID != want.ID || page.Content != want.Content || !page.CreatedAt.Equal(want.CreatedAt) ||
			page.Published != want.Published || !maps.Equal(page.Meta, want.Meta) || !page.DeletedAt.IsZero() {
			t.Fatalf("page %d = %+v, want %+v", i, page, want)
		}
		if page.BookID != book.ID || page.Book == nil || page.Book.ID != book.ID ||
			page.Book.Title != book.Title || page.Book.Rating == nil || *page.Book.Rating != *book.Rating {
			t.Fatalf("page %d joined %+v, want %+v", i, page.Book, book)
		}
	}
	// Bun encodes a nil map as 'null' in both INSERT and UPDATE.
	pages[0].Meta = nil
	if _, err := db.NewUpdate().Model(&pages[0]).Column("meta").WherePK().Exec(ctx); err != nil {
		t.Fatalf("clear metadata: %v", err)
	}
	if n, err := db.NewSelect().Model((*bunPage)(nil)).Where("meta IS NULL").Count(ctx); err != nil || n != 2 {
		t.Fatalf("null metadata count = %d, want 2, err %v", n, err)
	}
	if _, err := db.NewDelete().Model(&pages[0]).WherePK().Exec(ctx); err != nil {
		t.Fatalf("soft delete: %v", err)
	}
	if n, err := db.NewSelect().Model((*bunPage)(nil)).Count(ctx); err != nil || n != 1 {
		t.Fatalf("visible page count after soft delete = %d, want 1, err %v", n, err)
	}
}

func BenchmarkBunLookup(b *testing.B) {
	b.Run("Memory", func(b *testing.B) {
		benchmarkBunLookup(b, openBun(b, driver.OpenMemory()))
	})
	b.Run("File", func(b *testing.B) {
		benchmarkBunLookup(b, openBun(b, bunFilePool(b)))
	})
	b.Run("Embedded", func(b *testing.B) {
		_, dsn := serveCatalog(b, openCatalog(b, filepath.Join(b.TempDir(), "bun.vdb")))
		benchmarkBunLookup(b, openBun(b, bunWirePool(dsn)))
	})
	if os.Getenv("VIBEDB_TEST_CLUSTER_PGX") == "1" {
		b.Run("ClusterRF3", func(b *testing.B) {
			dsn, _ := acquireSharedORMCluster(b)
			benchmarkBunLookup(b, openBun(b, bunWirePool(dsn)))
		})
	}
}

func benchmarkBunLookup(b *testing.B, db *bun.DB) {
	ctx := b.Context()
	book := bunBook{Title: "The Last Unicorn"}
	if _, err := db.NewCreateTable().Model(&book).IfNotExists().Exec(ctx); err != nil {
		b.Fatal(err)
	}
	if _, err := db.NewInsert().Model(&book).Exec(ctx); err != nil {
		b.Fatal(err)
	}
	b.Run("Model", func(b *testing.B) {
		b.ReportAllocs()
		var got bunBook
		for b.Loop() {
			if err := db.NewSelect().Model(&got).Where("b.id = ?", book.ID).Scan(ctx); err != nil {
				b.Fatal(err)
			}
		}
		if got != book {
			b.Fatalf("lookup = %+v, want %+v", got, book)
		}
	})
	b.Run("Prepared", func(b *testing.B) {
		stmt, err := db.DB.PrepareContext(ctx, "SELECT id, title, rating FROM bun_books WHERE id = $1")
		if err != nil {
			b.Fatal(err)
		}
		defer stmt.Close()
		b.ReportAllocs()
		var got bunBook
		for b.Loop() {
			if err := stmt.QueryRowContext(ctx, book.ID).Scan(&got.ID, &got.Title, &got.Rating); err != nil {
				b.Fatal(err)
			}
		}
		if got != book {
			b.Fatalf("lookup = %+v, want %+v", got, book)
		}
	})
}
