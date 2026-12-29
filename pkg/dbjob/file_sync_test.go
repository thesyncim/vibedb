package dbjob

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/thesyncim/vibekit/pageio"
)

func TestFileStoreUsesPageioDataSync(t *testing.T) {
	if got, want := reflect.ValueOf(fileDataSync).Pointer(), reflect.ValueOf(pageio.DataSync).Pointer(); got != want {
		t.Fatalf("fileDataSync does not default to pageio.DataSync")
	}

	orig := fileDataSync
	t.Cleanup(func() { fileDataSync = orig })

	dir := t.TempDir()
	path := filepath.Join(dir, "catalog.jobs")
	var synced []string
	fileDataSync = func(f *os.File) error {
		synced = append(synced, f.Name())
		return orig(f)
	}

	ctx := t.Context()
	store := &FileStore{Path: path}
	r := Registry{Store: store}

	j, err := r.BeginDurable(ctx, "regress", Spec{Kind: Schema, Table: "attmp", Operation: "ALTER TABLE"}, true)
	if err != nil {
		t.Fatalf("BeginDurable: %v", err)
	}
	if err := j.Complete(ctx, nil); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// One parent directory sync on creation + one file sync per slot write
	// (BeginDurable and Complete).
	if len(synced) != 3 {
		t.Fatalf("expected 3 fileDataSync calls (parent dir + 2 writes), got %d: %v", len(synced), synced)
	}
	if synced[0] != dir {
		t.Fatalf("first sync target = %q, want parent dir %q", synced[0], dir)
	}
	if synced[1] != path || synced[2] != path {
		t.Fatalf("write sync targets = %v, want %q", synced[1:], path)
	}

	reopened := &FileStore{Path: path}
	defer reopened.Close()
	r2 := Registry{Store: reopened}
	jobs, err := r2.Inspect(ctx, "regress")
	if err != nil {
		t.Fatalf("Inspect after reopen: %v", err)
	}
	if len(jobs) != 1 || jobs[0].Operation != "ALTER TABLE" || jobs[0].Table != "attmp" || jobs[0].State != "succeeded" {
		t.Fatalf("unexpected reopened jobs: %+v", jobs)
	}
}

func TestFileStoreSyncErrorFaultsStore(t *testing.T) {
	orig := fileDataSync
	t.Cleanup(func() { fileDataSync = orig })

	boom := errors.New("injected sync failure")
	calls := 0
	fileDataSync = func(f *os.File) error {
		calls++
		if calls == 2 {
			return boom
		}
		return orig(f)
	}

	ctx := t.Context()
	store := &FileStore{Path: filepath.Join(t.TempDir(), "catalog.jobs")}
	defer store.Close()
	r := Registry{Store: store}

	if _, err := r.BeginDurable(ctx, "regress", Spec{Kind: Schema, Table: "attmp", Operation: "ALTER TABLE"}, true); !errors.Is(err, boom) {
		t.Fatalf("expected sync error %v, got %v", boom, err)
	}
	if !errors.Is(store.fault, boom) {
		t.Fatalf("expected store.fault=%v, got %v", boom, store.fault)
	}
}
