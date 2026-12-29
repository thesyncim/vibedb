package durable

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibedb/store"
)

const structuralCertificationBatchRows = 64

func TestCheckpointGroupCertificationSentinelRequiresExactError(t *testing.T) {
	if !isExactCheckpointGroupCertificationRequired(errCheckpointGroupCertificationRequired) {
		t.Fatal("exact certification sentinel was not recognized")
	}
	wrapped := fmt.Errorf("wrapped certification failure: %w", errCheckpointGroupCertificationRequired)
	joined := errors.Join(errCheckpointGroupCertificationRequired, errors.New("storage abort"))
	for name, err := range map[string]error{
		"wrapped":  wrapped,
		"joined":   joined,
		"pressure": ErrCheckpointGroupPressure,
	} {
		if isExactCheckpointGroupCertificationRequired(err) {
			t.Fatalf("%s error was accepted as an exact certification retry: %v", name, err)
		}
	}
}

func structuralCertificationOptions() Options {
	options := txnTestOptions()
	options.MaxBatchDocuments = structuralCertificationBatchRows
	options.MaxBatchBytes = 1 << 20
	options.ResidentBytes = 64 << 20
	return options
}

func structuralCertificationExactOptions(options Options) Options {
	options.Indexes = []store.IndexDefinition{{
		Name: "by_n", Paths: []string{"/n"},
	}}
	return options
}

func newStructuralCertificationGroupWithOptions(
	t *testing.T, options Options,
) (string, []NamedTable, *TxnLog, *CheckpointGroup, Options) {
	t.Helper()
	dir := t.TempDir()
	members := []NamedTable{
		openTxnNamedTable(t, dir, "system", options),
		openTxnNamedTable(t, dir, "user", options),
	}
	log, err := NewTxnLog(dir, TxnLogOptions{})
	if err != nil {
		t.Fatalf("NewTxnLog: %v", err)
	}
	t.Cleanup(func() { _ = log.Close() })
	group, err := NewCheckpointGroup(log, members, CheckpointGroupOptions{
		CheckpointEvery: 128,
	})
	if err != nil {
		_ = log.Close()
		t.Fatalf("NewCheckpointGroup: %v", err)
	}
	t.Cleanup(func() { _ = group.Close() })
	return dir, members, log, group, options
}

func structuralCertificationBatch(
	t testing.TB,
	group *CheckpointGroup,
	members []NamedTable,
	firstApplied uint64,
	writeNames map[string]bool,
	callbackCount *int,
) error {
	return structuralCertificationBatchWithValue(
		t, group, members, firstApplied, writeNames, callbackCount,
		func(row int) []byte {
			return []byte(fmt.Sprintf(`{"n":%d}`, row))
		},
	)
}

func structuralCertificationBatchWithValue(
	t testing.TB,
	group *CheckpointGroup,
	members []NamedTable,
	firstApplied uint64,
	writeNames map[string]bool,
	callbackCount *int,
	valueFor func(int) []byte,
) error {
	t.Helper()
	lastApplied := firstApplied + structuralCertificationBatchRows - 1
	return group.UpdateConsecutive(
		firstApplied, lastApplied, members, defaultTxnLimits(),
		func(database *DatabaseBatch) error {
			(*callbackCount)++
			for _, member := range members {
				if !writeNames[member.Name] {
					continue
				}
				write, err := database.Table(member.Name)
				if err != nil {
					return err
				}
				for row := int(firstApplied - 1); row < int(lastApplied); row++ {
					key := []byte(fmt.Sprintf("row-%08d", row))
					if err := write.Put(key, valueFor(row)); err != nil {
						return err
					}
				}
			}
			return nil
		},
	)
}

func structuralCertificationWideValue(row int) []byte {
	return fmt.Appendf(
		nil, `{"n":%d,"payload":%q}`, row,
		structuralCertificationPayload(row, 128),
	)
}

func structuralCertificationOverflowValue(row int) []byte {
	return fmt.Appendf(
		nil, `{"n":%d,"payload":%q}`, row,
		structuralCertificationPayload(row, 512),
	)
}

func structuralCertificationPayload(row, size int) []byte {
	const alphabet = "0123456789abcdefghijklmnopqrstuvwxyz"
	payload := make([]byte, size)
	state := uint64(row+1) * 0x9e3779b97f4a7c15
	for index := range payload {
		state ^= state >> 12
		state ^= state << 25
		state ^= state >> 27
		state *= 0x2545f4914f6cdd1d
		payload[index] = alphabet[state%uint64(len(alphabet))]
	}
	return payload
}

// structuralCertificationUnindexedBoundaryRows uses the same canonical rows
// as the group test to find the 64 KiB compact-stripe boundary. Rounding down
// to a whole publication leaves the next 64-row batch as the first overflowing
// publication, independently of the maintained 256-slot geometry.
func structuralCertificationUnindexedBoundaryRows(t testing.TB) int {
	t.Helper()
	records := make([]storeio.CommonPrimaryLeafRecord, storeio.CompactPrimaryStripeMaxRows)
	for row := range records {
		records[row] = storeio.CommonPrimaryLeafRecord{
			Key: []byte(fmt.Sprintf("row-%08d", row)),
			Value: storeio.CommonPrimaryLeafValue{
				Inline: structuralCertificationWideValue(row),
			},
		}
	}
	planner, err := storeio.NewPrimaryValueLeafWindowPlannerOptions(nil, false)
	if err != nil {
		t.Fatalf("create compact boundary planner: %v", err)
	}
	count, extent, _, err := planner.PlanUnplaced(
		records, storeio.CommonPrimaryLeafMaxExtentBytes,
	)
	if err != nil {
		t.Fatalf("plan compact boundary: %v", err)
	}
	if count <= storeio.CommonPrimaryLeafWideSlots ||
		count >= storeio.CompactPrimaryStripeMaxRows ||
		extent > storeio.CommonPrimaryLeafMaxExtentBytes {
		t.Fatalf("compact boundary = %d rows/%d bytes, want byte-limited range in (%d,%d)",
			count, extent, storeio.CommonPrimaryLeafWideSlots,
			storeio.CompactPrimaryStripeMaxRows)
	}
	seedRows := count / structuralCertificationBatchRows * structuralCertificationBatchRows
	if seedRows <= storeio.CommonPrimaryLeafWideSlots || seedRows+structuralCertificationBatchRows <= count {
		t.Fatalf("rounded compact boundary = %d of %d rows, next batch would not overflow", seedRows, count)
	}
	return seedRows
}

func structuralNamedTablesFromHandles(
	collections []*Table,
) []NamedTable {
	result := make([]NamedTable, len(collections))
	for index, collection := range collections {
		name := "system"
		if index == 1 {
			name = "user"
		}
		result[index] = NamedTable{Name: name, Table: collection}
	}
	return result
}

func requireStructuralCertificationRows(
	t testing.TB, collection *Table, first, last int, present bool,
) {
	requireStructuralCertificationRowsWithValue(
		t, collection, first, last, present,
		func(row int) []byte { return []byte(fmt.Sprintf(`{"n":%d}`, row)) },
	)
}

func requireStructuralCertificationRowsWithValue(
	t testing.TB, collection *Table, first, last int, present bool,
	valueFor func(int) []byte,
) {
	t.Helper()
	for row := first; row < last; row++ {
		key := []byte(fmt.Sprintf("row-%08d", row))
		want := valueFor(row)
		got, found, err := collection.AppendRaw(nil, key)
		if err != nil {
			t.Fatalf("row %d read: %v", row, err)
		}
		if found != present {
			t.Fatalf("row %d found=%v, want %v", row, found, present)
		}
		if present && string(got) != string(want) {
			t.Fatalf("row %d = %q, want %q", row, got, want)
		}
	}
}

func requireStructuralCertificationSnapshotRowsWithValue(
	t testing.TB, snapshot *Snapshot, first, last int, present bool,
	valueFor func(int) []byte,
) {
	t.Helper()
	for row := first; row < last; row++ {
		key := []byte(fmt.Sprintf("row-%08d", row))
		want := valueFor(row)
		got, found, err := snapshot.AppendRaw(nil, key)
		if err != nil {
			t.Fatalf("snapshot row %d read: %v", row, err)
		}
		if found != present {
			t.Fatalf("snapshot row %d found=%v, want %v", row, found, present)
		}
		if present && string(got) != string(want) {
			t.Fatalf("snapshot row %d = %q, want %q", row, got, want)
		}
	}
}

func openStructuralCertificationCopy(
	t *testing.T, dir string, options Options,
) ([]*Table, *TxnLog, *CheckpointGroup) {
	t.Helper()
	names := []string{"system", "user"}
	requests := make([]TransactionTableOpen, len(names))
	files := make([]*os.File, len(names))
	for index, name := range names {
		file, err := os.OpenFile(filepath.Join(dir, name+".vjc"), os.O_RDWR, 0)
		if err != nil {
			t.Fatalf("open copied member %q: %v", name, err)
		}
		files[index] = file
		requests[index] = TransactionTableOpen{File: file, Options: options}
	}
	collections, log, group, err := OpenTablesWithCheckpointGroup(
		dir, TxnLogOptions{}, requests, names,
		CheckpointGroupOptions{CheckpointEvery: 128},
	)
	if err != nil {
		for _, file := range files {
			_ = file.Close()
		}
		t.Fatalf("open copied checkpoint group: %v", err)
	}
	t.Cleanup(func() {
		_ = group.Close()
		for _, collection := range collections {
			_ = collection.Close()
		}
		_ = log.Close()
		for _, file := range files {
			_ = file.Close()
		}
	})
	return collections, log, group
}
