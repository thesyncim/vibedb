package documents_test

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"

	vibedb "github.com/thesyncim/vibedb/documents"
	"github.com/thesyncim/vibedb/store/durable"
)

// The facade stores JSON documents on every profile and every write path.
// Engine.OpaqueValues is a low-level durable mode: accepting it here used to
// make direct, lazy-first, and transactional writes disagree about whether
// arbitrary bytes were legal.
func TestFacadeRejectsOpaqueValuesOptionOnEveryProfile(t *testing.T) {
	base := t.TempDir()
	profiles := map[string]vibedb.Durability{
		"durable": vibedb.Durable, "buffered": vibedb.Buffered, "memory": vibedb.Memory,
	}
	for name, profile := range profiles {
		path := filepath.Join(base, "db", name)
		_, err := vibedb.Open(path, vibedb.WithAdvancedOptions(vibedb.AdvancedOptions{
			Durability: profile,
			Engine:     durable.Options{OpaqueValues: true},
		}))
		if !errors.Is(err, vibedb.ErrInvalidOptions) {
			t.Fatalf("%s Open error = %v, want ErrInvalidOptions", name, err)
		}
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Fatalf("%s rejected Open touched path: %v", name, err)
		}
	}

	file, err := os.CreateTemp(base, "borrowed-*.vdb")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	_, err = vibedb.OpenFile(file, vibedb.AdvancedOptions{
		Engine: durable.Options{OpaqueValues: true},
	})
	if !errors.Is(err, vibedb.ErrInvalidOptions) {
		t.Fatalf("OpenFile error = %v, want ErrInvalidOptions", err)
	}
	if info, err := file.Stat(); err != nil || info.Size() != 0 {
		t.Fatalf("rejected OpenFile wrote to the descriptor: size=%d err=%v", info.Size(), err)
	}
}

// A zero-option reopen adopts each file's persisted value mode, so a directory
// may hold an opaque collection written by the low-level engine. Open fails
// closed rather than returning non-JSON bytes through APIs documented to
// return canonical JSON; a per-handle gate would miss read-only transaction
// cuts, which borrow every collection's snapshot directly.
func TestFacadeOpenRefusesDatabaseWithOpaqueCollection(t *testing.T) {
	profiles := map[string]vibedb.Durability{
		"durable": vibedb.Durable, "buffered": vibedb.Buffered,
	}
	for name, profile := range profiles {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "db")
			db, err := vibedb.Open(path, vibedb.WithDurability(profile))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := db.Collection("docs").Put("k", []byte(`{"a":1}`)); err != nil {
				t.Fatal(err)
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}

			raw := []byte{0xff, 0x00, 'n', 'o', 't', ' ', 'j', 's', 'o', 'n'}
			engine, err := durable.OpenDatabase(path, durable.DatabaseOptions{})
			if err != nil {
				t.Fatal(err)
			}
			blobs, err := engine.CreateCollection("blobs", durable.Options{OpaqueValues: true})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := blobs.Put([]byte("k"), raw); err != nil {
				t.Fatal(err)
			}
			if err := engine.Close(); err != nil {
				t.Fatal(err)
			}

			if _, err := vibedb.Open(path, vibedb.WithDurability(profile)); !errors.Is(err, vibedb.ErrOpaqueCollection) {
				t.Fatalf("Open error = %v, want ErrOpaqueCollection", err)
			}

			// The refusal released every engine handle and mutated nothing.
			engine, err = durable.OpenDatabase(path, durable.DatabaseOptions{})
			if err != nil {
				t.Fatal(err)
			}
			defer engine.Close()
			blobs, ok := engine.Collection("blobs")
			if !ok {
				t.Fatal("opaque collection disappeared")
			}
			value, found, err := blobs.AppendRaw(nil, []byte("k"))
			if err != nil || !found || !bytes.Equal(value, raw) {
				t.Fatalf("opaque value = %x, %v, %v", value, found, err)
			}
		})
	}
}

func TestOpenFileRefusesOpaqueCollectionAndLeavesDescriptorOpen(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "opaque-*.vdb")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	collection, err := durable.Create(file, durable.Options{OpaqueValues: true})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := collection.Put([]byte("k"), []byte{0xff}); err != nil {
		t.Fatal(err)
	}
	if err := collection.Close(); err != nil {
		t.Fatal(err)
	}

	if _, err := vibedb.OpenFile(file, vibedb.AdvancedOptions{}); !errors.Is(err, vibedb.ErrOpaqueCollection) {
		t.Fatalf("OpenFile error = %v, want ErrOpaqueCollection", err)
	}
	// The descriptor stays owned by the caller and usable by the engine.
	collection, err = durable.Open(file, durable.Options{})
	if err != nil {
		t.Fatalf("reopen after refused OpenFile: %v", err)
	}
	if err := collection.Close(); err != nil {
		t.Fatal(err)
	}
}
