package driver

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestCatalogJobFrame(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "catalog")
	open := func() (*Database, *Session) {
		db, err := Open(path)
		if err != nil {
			t.Fatal(err)
		}
		s, err := db.NewSession(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return db, s
	}
	db, s := open()
	for _, stmt := range []string{"CREATE TABLE accounts (id STRING PRIMARY KEY, score INTEGER)", "CREATE INDEX by_score ON accounts(score)"} {
		p := runtimePrepare(t, s, stmt)
		if _, err := p.Exec(ctx, nil); err != nil {
			t.Fatal(err)
		}
		p.Close()
	}
	jobs, err := s.Jobs(ctx)
	if err != nil || len(jobs) != 2 {
		t.Fatal(jobs, err)
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err = os.Stat(path + ".jobs"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unexpected independent journal %v", err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	_, frame, err := splitCatalogCommit(raw)
	if err != nil || len(frame) == 0 {
		t.Fatal(len(frame), err)
	}
	frame[0] ^= 1
	if _, err := UnwrapCatalogEnvelope(raw); !errors.Is(err, ErrCatalogCorrupt) {
		t.Fatalf("corrupt job accepted: %v", err)
	}
	db, s = open()
	defer db.Close()
	defer s.Close()
	reopened, err := s.Jobs(ctx)
	if err != nil || len(reopened) != 2 || reopened[0] != jobs[0] || reopened[1] != jobs[1] || jobs[1].State != "succeeded" {
		t.Fatal(reopened, err)
	}
}

func BenchmarkCatalogJobDDL(b *testing.B) {
	ctx := b.Context()
	db, err := Open(filepath.Join(b.TempDir(), "catalog"))
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	s, err := db.NewSession(ctx)
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()
	pair := func() {
		for _, text := range []string{"CREATE TABLE accounts (id STRING PRIMARY KEY, score INTEGER)", "DROP TABLE accounts"} {
			p, err := s.Prepare(ctx, text)
			if err != nil {
				b.Fatal(err)
			}
			if _, err = p.Exec(ctx, nil); err != nil {
				b.Fatal(err)
			}
			p.Close()
		}
	}
	for range 16 {
		pair()
	}
	b.ReportAllocs()
	for b.Loop() {
		pair()
	}
}
