package durable

import (
	"errors"
	"testing"
)

func TestTxnLogRejectedMemberDoesNotContaminateRegistry(t *testing.T) {
	tests := []struct {
		name        string
		invalid     func(*testing.T, string) NamedTable
		wantInvalid error
	}{
		{
			name: "wrong directory",
			invalid: func(t *testing.T, _ string) NamedTable {
				return openTxnNamedTable(
					t, t.TempDir(), "foreign", txnTestOptions(),
				)
			},
			wantInvalid: ErrTransactionLogDirectoryMismatch,
		},
		{
			name: "stale closed handle",
			invalid: func(t *testing.T, dir string) NamedTable {
				stale := openTxnNamedTable(
					t, dir, "stale", txnTestOptions(),
				)
				if err := stale.Table.Close(); err != nil {
					t.Fatalf("close stale participant: %v", err)
				}
				return stale
			},
			wantInvalid: ErrTxnTable,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			a := openTxnNamedTable(t, dir, "a", txnTestOptions())
			b := openTxnNamedTable(t, dir, "b", txnTestOptions())
			invalid := tc.invalid(t, dir)
			log, err := NewTxnLog(dir, TxnLogOptions{})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = log.Close() })

			err = UpdateTables(
				log, []NamedTable{a, invalid}, defaultTxnLimits(),
				func(batch *DatabaseBatch) error {
					left, err := batch.Table("a")
					if err != nil {
						return err
					}
					right, err := batch.Table(invalid.Name)
					if err != nil {
						return err
					}
					if err := left.Put([]byte("rejected"), []byte(`{"n":1}`)); err != nil {
						return err
					}
					return right.Put([]byte("rejected"), []byte(`{"n":1}`))
				},
			)
			if !errors.Is(err, tc.wantInvalid) {
				t.Fatalf("invalid commit = %v, want %v", err, tc.wantInvalid)
			}
			if registered := log.registeredTables(); len(registered) != 0 {
				t.Fatalf("invalid commit registered %d tables, want 0", len(registered))
			}

			if err := UpdateTables(
				log, []NamedTable{a, b}, defaultTxnLimits(),
				func(batch *DatabaseBatch) error {
					return putTxnPair(t, batch, "a", "b")
				},
			); err != nil {
				t.Fatalf("valid A+B retry after rejected member: %v", err)
			}
			for _, member := range []NamedTable{a, b} {
				doc, found := collectionDoc(t, member.Table, "k")
				if !found || doc != `{"n":1}` {
					t.Fatalf("%s/k = %q,%v, want committed", member.Name, doc, found)
				}
			}
		})
	}
}
