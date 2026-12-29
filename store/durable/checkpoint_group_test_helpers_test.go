package durable

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
)

func copyCheckpointGroupDirectory(t testing.TB, source string) string {
	t.Helper()
	destination := t.TempDir()
	entries, err := os.ReadDir(source)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		info, err := entry.Info()
		if err != nil {
			t.Fatal(err)
		}
		if !info.Mode().IsRegular() {
			continue
		}
		input, err := os.Open(filepath.Join(source, entry.Name()))
		if err != nil {
			t.Fatal(err)
		}
		output, err := os.OpenFile(
			filepath.Join(destination, entry.Name()),
			os.O_CREATE|os.O_EXCL|os.O_RDWR, info.Mode().Perm(),
		)
		if err == nil {
			_, err = io.Copy(output, input)
		}
		err = errors.Join(err, input.Close())
		if output != nil {
			err = errors.Join(err, output.Sync(), output.Close())
		}
		if err != nil {
			t.Fatalf("copy %q: %v", entry.Name(), err)
		}
	}
	return destination
}

func checkpointGroupDirectoryBytes(t testing.TB, dir string) map[string][]byte {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	result := make(map[string][]byte, len(entries))
	for _, entry := range entries {
		info, err := entry.Info()
		if err != nil {
			t.Fatal(err)
		}
		if !info.Mode().IsRegular() {
			continue
		}
		result[entry.Name()], err = os.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil {
			t.Fatal(err)
		}
	}
	return result
}

func requireCheckpointGroupDirectoryBytes(
	t testing.TB, dir string, want map[string][]byte,
) {
	t.Helper()
	got := checkpointGroupDirectoryBytes(t, dir)
	if len(got) != len(want) {
		t.Fatalf("directory entries changed: got %d, want %d", len(got), len(want))
	}
	for name, wantBytes := range want {
		gotBytes, ok := got[name]
		if !ok {
			t.Fatalf("directory entry %q disappeared", name)
		}
		if !bytes.Equal(gotBytes, wantBytes) {
			t.Fatalf("directory entry %q changed during rejected generic recovery", name)
		}
	}
}

func openCheckpointGroupTestCopy(
	t *testing.T, dir string,
) ([]*Table, *TxnLog, *CheckpointGroup) {
	return openCheckpointGroupTestCopyNames(t, dir, "system", "user")
}

func openCheckpointGroupTestCopyNames(
	t *testing.T, dir string, names ...string,
) ([]*Table, *TxnLog, *CheckpointGroup) {
	t.Helper()
	requests := make([]TransactionTableOpen, len(names))
	files := make([]*os.File, len(names))
	for i, name := range names {
		file, err := os.OpenFile(filepath.Join(dir, name+".vjc"), os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		files[i] = file
		requests[i] = TransactionTableOpen{File: file, Options: txnTestOptions()}
	}
	collections, log, group, err := OpenTablesWithCheckpointGroup(
		dir, TxnLogOptions{}, requests, names,
		CheckpointGroupOptions{CheckpointEvery: 8},
	)
	if err != nil {
		for _, file := range files {
			_ = file.Close()
		}
		t.Fatalf("OpenTablesWithCheckpointGroup: %v", err)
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

func closeCheckpointGroupTestHandles(
	t testing.TB,
	collections []*Table,
	log *TxnLog,
	group *CheckpointGroup,
) {
	t.Helper()
	var err error
	if group != nil {
		err = errors.Join(err, group.Close())
	}
	for _, collection := range collections {
		if collection != nil {
			err = errors.Join(err, collection.Close())
		}
	}
	if log != nil {
		err = errors.Join(err, log.Close())
	}
	if err != nil {
		t.Fatalf("close checkpoint-group test handles: %v", err)
	}
}

func checkpointGroupTestOpenRequests(
	t *testing.T, dir string,
) ([]TransactionTableOpen, []*os.File) {
	t.Helper()
	names := []string{"system", "user"}
	requests := make([]TransactionTableOpen, len(names))
	files := make([]*os.File, len(names))
	for i, name := range names {
		file, err := os.OpenFile(filepath.Join(dir, name+".vjc"), os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		files[i] = file
		requests[i] = TransactionTableOpen{File: file, Options: txnTestOptions()}
	}
	return requests, files
}

func (group *CheckpointGroup) clearTestPoison() {
	if group == nil {
		return
	}
	group.mu.Lock()
	group.poison = nil
	if group.log != nil {
		group.log.poison = nil
	}
	group.mu.Unlock()
}
