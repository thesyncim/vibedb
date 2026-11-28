package driver

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/store/durable"
)

func TestCatalogEnvelopeBitRotFailsClosed(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "catalog.vdb")

	sqlDB, err := stdsql.Open("vibedb", path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE items (id INT PRIMARY KEY, name TEXT)`); err != nil {
		_ = sqlDB.Close()
		t.Fatal(err)
	}
	if _, err := sqlDB.ExecContext(ctx, `CREATE INDEX idx_items_name ON items (name)`); err != nil {
		_ = sqlDB.Close()
		t.Fatal(err)
	}
	if err := sqlDB.Close(); err != nil {
		t.Fatal(err)
	}

	original, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.HasPrefix(original, catalogEnvelopeMagic[:]) {
		t.Fatalf("catalog file missing envelope magic prefix")
	}
	payload, err := unwrapCatalogEnvelope(original)
	if err != nil {
		t.Fatalf("unwrap valid catalog envelope: %v", err)
	}

	assertOpenCorrupt := func(t *testing.T, mutated []byte) {
		t.Helper()
		if err := os.WriteFile(path, mutated, 0o600); err != nil {
			t.Fatal(err)
		}
		opened, openErr := Open(path)
		if opened != nil {
			_ = opened.Close()
			t.Fatal("corrupted catalog opened instead of failing closed")
		}
		if !errors.Is(openErr, ErrCatalogCorrupt) {
			t.Fatalf("Open(corrupted catalog) = %v, want ErrCatalogCorrupt", openErr)
		}
	}

	t.Run("single_byte_flip_valid_json_payload", func(t *testing.T) {
		mutated := bytes.Clone(original)
		idx := bytes.Index(mutated[integrityEnvelopeHeaderBytes:], []byte(`"idx_items_name"`))
		if idx < 0 {
			t.Fatal("expected index name in catalog payload")
		}
		// Flip 'x' -> 'y' inside the JSON string, keeping 100% valid JSON.
		pos := integrityEnvelopeHeaderBytes + idx + 3
		mutated[pos] = 'y'
		assertOpenCorrupt(t, mutated)
	})

	t.Run("single_bit_flip_digest_header", func(t *testing.T) {
		mutated := bytes.Clone(original)
		mutated[integrityEnvelopeMagicBytes+7] ^= 0x01
		assertOpenCorrupt(t, mutated)
	})

	t.Run("single_bit_flip_magic_header", func(t *testing.T) {
		mutated := bytes.Clone(original)
		mutated[0] ^= 0x01
		assertOpenCorrupt(t, mutated)
	})

	t.Run("unwrapped_raw_json_rejected", func(t *testing.T) {
		assertOpenCorrupt(t, payload)
	})

	t.Run("truncated_envelopes_rejected", func(t *testing.T) {
		for _, n := range []int{0, 1, 20, integrityEnvelopeHeaderBytes} {
			assertOpenCorrupt(t, original[:n])
		}
	})

	t.Run("cross_domain_sequence_envelope_rejected", func(t *testing.T) {
		assertOpenCorrupt(t, wrapSequenceEnvelope(payload))
	})

	if err := os.WriteFile(path, original, 0o600); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(path)
	if err != nil {
		t.Fatalf("reopen restored catalog: %v", err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestSequenceStateEnvelopeBitRotFailsClosed(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "seqrot.vdb")

	sqlDB, err := stdsql.Open("vibedb", path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sqlDB.ExecContext(ctx, `CREATE SEQUENCE seq_rot START 1`); err != nil {
		_ = sqlDB.Close()
		t.Fatal(err)
	}
	// Persist persisted_value=128 in .sequences so we can test the exact
	// single-digit flip 128 -> 108 (keeping valid JSON).
	var setResult int64
	if err := sqlDB.QueryRowContext(ctx, `SELECT setval('seq_rot', 128, true)`).Scan(&setResult); err != nil {
		_ = sqlDB.Close()
		t.Fatal(err)
	}
	if setResult != 128 {
		_ = sqlDB.Close()
		t.Fatalf("setval = %d, want 128", setResult)
	}
	if err := sqlDB.Close(); err != nil {
		t.Fatal(err)
	}

	seqPath := path + ".sequences"
	original, err := os.ReadFile(seqPath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.HasPrefix(original, sequenceEnvelopeMagic[:]) {
		t.Fatalf("sequence state file missing envelope magic prefix")
	}
	payload, err := unwrapSequenceEnvelope(original)
	if err != nil {
		t.Fatalf("unwrap valid sequence envelope: %v", err)
	}
	if !bytes.Contains(payload, []byte(`"persisted_value":128`)) {
		t.Fatalf("expected persisted_value:128 in sequence payload, got %s", payload)
	}

	assertOpenSeqCorrupt := func(t *testing.T, mutated []byte) {
		t.Helper()
		if err := os.WriteFile(seqPath, mutated, 0o600); err != nil {
			t.Fatal(err)
		}
		opened, openErr := Open(path)
		if opened != nil {
			_ = opened.Close()
			t.Fatal("corrupted .sequences opened instead of failing closed")
		}
		if !errors.Is(openErr, ErrSequenceStateCorrupt) {
			t.Fatalf("Open(corrupted .sequences) = %v, want ErrSequenceStateCorrupt", openErr)
		}
	}

	t.Run("single_digit_flip_128_to_108_valid_json", func(t *testing.T) {
		mutated := bytes.Replace(bytes.Clone(original), []byte(`"persisted_value":128`), []byte(`"persisted_value":108`), 1)
		if bytes.Equal(mutated, original) {
			t.Fatal("failed to mutate persisted_value")
		}
		assertOpenSeqCorrupt(t, mutated)
	})

	t.Run("single_bit_flip_digest_header", func(t *testing.T) {
		mutated := bytes.Clone(original)
		mutated[integrityEnvelopeMagicBytes+11] ^= 0x80
		assertOpenSeqCorrupt(t, mutated)
	})

	t.Run("unwrapped_raw_json_rejected", func(t *testing.T) {
		assertOpenSeqCorrupt(t, payload)
	})

	t.Run("truncated_and_empty_files_rejected", func(t *testing.T) {
		for _, n := range []int{0, 1, 16, integrityEnvelopeHeaderBytes} {
			assertOpenSeqCorrupt(t, original[:n])
		}
	})

	t.Run("cross_domain_catalog_envelope_rejected", func(t *testing.T) {
		assertOpenSeqCorrupt(t, wrapCatalogEnvelope(payload))
	})

	// Restore original .sequences and verify sequence continues from 129.
	if err := os.WriteFile(seqPath, original, 0o600); err != nil {
		t.Fatal(err)
	}
	sqlDB2, err := stdsql.Open("vibedb", path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sqlDB2.Close() }()
	var nextVal int64
	if err := sqlDB2.QueryRowContext(ctx, `SELECT nextval('seq_rot')`).Scan(&nextVal); err != nil {
		t.Fatalf("nextval after restore: %v", err)
	}
	if nextVal != 129 {
		t.Fatalf("nextval after restore = %d, want 129", nextVal)
	}
}

func TestDropLastSequenceSyncsParentDirectoryAfterRemove(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "dropseq.vdb")

	connector, err := openConnector(path)
	if err != nil {
		t.Fatal(err)
	}
	sqlDB := stdsql.OpenDB(connector)
	defer func() { _ = sqlDB.Close() }()

	if _, err := sqlDB.ExecContext(ctx, `CREATE SEQUENCE last_seq START 1`); err != nil {
		t.Fatal(err)
	}
	var v int64
	if err := sqlDB.QueryRowContext(ctx, `SELECT nextval('last_seq')`).Scan(&v); err != nil {
		t.Fatal(err)
	}

	core := connector.db
	seqPath := core.sequenceStatePath()
	parentDir := filepath.Dir(seqPath)
	if _, err := os.Stat(seqPath); err != nil {
		t.Fatalf("expected .sequences to exist before DROP SEQUENCE: %v", err)
	}

	type syncEvent struct {
		dir            string
		seqFileExisted bool
	}
	var events []syncEvent
	core.syncDir = func(dir string) error {
		_, statErr := os.Stat(seqPath)
		events = append(events, syncEvent{
			dir:            dir,
			seqFileExisted: statErr == nil,
		})
		return syncDirectory(dir)
	}

	if _, err := sqlDB.ExecContext(ctx, `DROP SEQUENCE last_seq`); err != nil {
		t.Fatalf("DROP SEQUENCE last_seq: %v", err)
	}
	if _, err := os.Stat(seqPath); !os.IsNotExist(err) {
		t.Fatalf("expected .sequences to be removed, stat err = %v", err)
	}

	postRemoveSyncs := 0
	for _, ev := range events {
		if ev.dir == parentDir && !ev.seqFileExisted {
			postRemoveSyncs++
		}
	}
	if postRemoveSyncs == 0 {
		t.Fatalf("DROP SEQUENCE did not call directorySync(%q) after os.Remove(.sequences); events=%+v", parentDir, events)
	}

	// Verify directorySync failure after os.Remove surfaces ErrCommitOutcomeUnknown.
	core.syncDir = nil
	if _, err := sqlDB.ExecContext(ctx, `CREATE SEQUENCE fail_sync_seq START 1`); err != nil {
		t.Fatal(err)
	}
	if err := sqlDB.QueryRowContext(ctx, `SELECT nextval('fail_sync_seq')`).Scan(&v); err != nil {
		t.Fatal(err)
	}

	injected := errors.New("injected parent dirsync failure")
	core.syncDir = func(dir string) error {
		if dir == parentDir {
			if _, statErr := os.Stat(seqPath); os.IsNotExist(statErr) {
				return injected
			}
		}
		return syncDirectory(dir)
	}
	_, dropErr := sqlDB.ExecContext(ctx, `DROP SEQUENCE fail_sync_seq`)
	if !errors.Is(dropErr, durable.ErrCommitOutcomeUnknown) || !errors.Is(dropErr, injected) {
		t.Fatalf("DROP SEQUENCE with post-remove dirsync failure = %v, want ErrCommitOutcomeUnknown wrapping injected", dropErr)
	}
}
