package query

import (
	"bufio"
	"encoding/binary"
	"errors"
	"os"
	"testing"
)

func TestCorruptSpillRowsFailClosed(t *testing.T) {
	t.Run("decoder", func(t *testing.T) {
		path := t.TempDir() + "/bad-spill"
		if err := os.WriteFile(path, []byte("not a spill stream"), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := openRowCursor(
			&plan{}, spillRun{path: path},
		); !errors.Is(err, ErrSpillCorrupt) {
			t.Fatalf("decoder error = %v, want ErrSpillCorrupt", err)
		}
	})

	t.Run("truncated_frame", func(t *testing.T) {
		path := t.TempDir() + "/truncated-spill"
		var raw []byte
		raw = append(raw, spillRowsMagic[:]...)
		raw = binary.LittleEndian.AppendUint32(raw, 64)
		raw = append(raw, 1, 2, 3) // far fewer than 64 bytes
		if err := os.WriteFile(path, raw, 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := openRowCursor(
			&plan{}, spillRun{path: path},
		); !errors.Is(err, ErrSpillCorrupt) {
			t.Fatalf("truncated frame error = %v, want ErrSpillCorrupt", err)
		}
	})

	t.Run("shape", func(t *testing.T) {
		run := writeTestSpillRow(t, fileRow{})
		p := &plan{columns: make([]planColumn, 1)}
		if _, err := openRowCursor(p, run); !errors.Is(err, ErrSpillCorrupt) {
			t.Fatalf("shape error = %v, want ErrSpillCorrupt", err)
		}
	})

	t.Run("number", func(t *testing.T) {
		run := writeTestSpillRow(t, fileRow{
			values: []scalar{{kind: kindNumber, num: []byte("01")}},
		})
		p := &plan{columns: make([]planColumn, 1)}
		if _, err := openRowCursor(p, run); !errors.Is(err, ErrSpillCorrupt) {
			t.Fatalf("number error = %v, want ErrSpillCorrupt", err)
		}
	})
}

func TestCorruptSpillGroupShapeFailsClosed(t *testing.T) {
	run := writeTestSpillGroup(t, fileGroup{})
	var budget aggregateBudget
	budget.begin(defaultAggregateBytes)
	if _, err := openGroupCursor(
		run, &budget, []planColumn{{agg: aggCount}}, 1,
	); !errors.Is(err, ErrSpillCorrupt) {
		t.Fatalf("group shape error = %v, want ErrSpillCorrupt", err)
	}
}

func writeTestSpillRow(t testing.TB, row fileRow) spillRun {
	t.Helper()
	buf := appendSpillRow(make([]byte, 4, 256), row)
	return writeTestSpillFrame(t, spillRowsMagic, buf)
}

func writeTestSpillGroup(t testing.TB, group fileGroup) spillRun {
	t.Helper()
	var scratch []byte
	buf := appendSpillGroup(make([]byte, 4, 256), group, &scratch)
	return writeTestSpillFrame(t, spillGroupsMagic, buf)
}

func writeTestSpillFrame(t testing.TB, magic [4]byte, buf []byte) spillRun {
	t.Helper()
	file, err := os.CreateTemp(t.TempDir(), "spill-*")
	if err != nil {
		t.Fatal(err)
	}
	w := bufio.NewWriter(file)
	if _, err := w.Write(magic[:]); err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	if err := writeSpillFrame(w, buf); err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	if err := w.Flush(); err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	info, err := file.Stat()
	if closeErr := file.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		t.Fatal(err)
	}
	return spillRun{path: file.Name(), size: info.Size()}
}
