package pgwire

import (
	"bytes"
	"encoding/binary"
	"io"
	"testing"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

func decodeCommandCompleteFrame(t *testing.T, frame []byte) string {
	t.Helper()
	if len(frame) < 6 {
		t.Fatalf("frame too short: %d bytes", len(frame))
	}
	if frame[0] != msgCommandComplete {
		t.Fatalf("tag = %q, want %q", frame[0], msgCommandComplete)
	}
	wantLen := int(binary.BigEndian.Uint32(frame[1:5])) + 1
	if len(frame) != wantLen {
		t.Fatalf("frame len = %d, header says %d", len(frame), wantLen)
	}
	if frame[len(frame)-1] != 0 {
		t.Fatalf("missing NUL terminator")
	}
	return string(frame[5 : len(frame)-1])
}

func TestCommandTagZeroAlloc(t *testing.T) {
	t.Run("exact_wire_encoding", func(t *testing.T) {
		var dst bytes.Buffer
		w := newWriter(&dst, 256)

		check := func(name string, emit func(), want string) {
			t.Helper()
			dst.Reset()
			emit()
			if err := w.flush(); err != nil {
				t.Fatalf("%s flush: %v", name, err)
			}
			if got := decodeCommandCompleteFrame(t, dst.Bytes()); got != want {
				t.Fatalf("%s = %q, want %q", name, got, want)
			}
		}

		check("select_0", func() { w.commandCompleteSelect(0) }, "SELECT 0")
		check("select_42", func() { w.commandCompleteSelect(42) }, "SELECT 42")
		check("copy_0", func() { w.commandCompleteCopy(0) }, "COPY 0")
		check("copy_1000", func() { w.commandCompleteCopy(1000) }, "COPY 1000")
		check("insert_1", func() { w.commandCompleteRuntime(sqlast.KindInsert, 1, "") }, "INSERT 0 1")
		check("insert_0", func() { w.commandCompleteRuntime(sqlast.KindInsert, 0, "") }, "INSERT 0 0")
		check("update_5", func() { w.commandCompleteRuntime(sqlast.KindUpdate, 5, "") }, "UPDATE 5")
		check("delete_3", func() { w.commandCompleteRuntime(sqlast.KindDelete, 3, "") }, "DELETE 3")
		check("merge_7", func() { w.commandCompleteRuntime(sqlast.KindMerge, 7, "") }, "MERGE 7")
		check("create_table", func() { w.commandCompleteRuntime(sqlast.KindCreateTable, 0, "") }, "CREATE TABLE")
		check("create_view", func() { w.commandCompleteRuntime(sqlast.KindCreateView, 0, "CREATE VIEW v AS SELECT 1") }, "CREATE VIEW")
		check("create_matview", func() { w.commandCompleteRuntime(sqlast.KindCreateView, 0, "CREATE MATERIALIZED VIEW mv AS SELECT 1") }, "CREATE MATERIALIZED VIEW")
		check("drop_view", func() { w.commandCompleteRuntime(sqlast.KindDropView, 0, "DROP VIEW v") }, "DROP VIEW")
		check("drop_matview", func() { w.commandCompleteRuntime(sqlast.KindDropView, 0, "DROP MATERIALIZED VIEW mv") }, "DROP MATERIALIZED VIEW")
	})

	t.Run("zero_allocs_per_call", func(t *testing.T) {
		w := newWriter(io.Discard, 4096)
		// Warm w.out once.
		w.commandCompleteSelect(123456)
		_ = w.flush()

		cases := []struct {
			name string
			fn   func()
		}{
			{"select", func() { w.commandCompleteSelect(123456) }},
			{"copy", func() { w.commandCompleteCopy(987654) }},
			{"insert", func() { w.commandCompleteRuntime(sqlast.KindInsert, 123456, "") }},
			{"update", func() { w.commandCompleteRuntime(sqlast.KindUpdate, 123456, "") }},
			{"delete", func() { w.commandCompleteRuntime(sqlast.KindDelete, 123456, "") }},
			{"merge", func() { w.commandCompleteRuntime(sqlast.KindMerge, 123456, "") }},
			{"create_table", func() { w.commandCompleteRuntime(sqlast.KindCreateTable, 0, "") }},
		}
		for _, tc := range cases {
			allocs := testing.AllocsPerRun(1000, tc.fn)
			if allocs != 0 {
				t.Errorf("%s: got %.2f allocs/run, want 0", tc.name, allocs)
			}
		}
	})
}

func BenchmarkCommandTagSelect(b *testing.B) {
	w := newWriter(io.Discard, 4096)
	w.commandCompleteSelect(42)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		w.commandCompleteSelect(i)
	}
}

func BenchmarkCommandTagInsert(b *testing.B) {
	w := newWriter(io.Discard, 4096)
	w.commandCompleteRuntime(sqlast.KindInsert, 1, "")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		w.commandCompleteRuntime(sqlast.KindInsert, int64(i), "")
	}
}

func BenchmarkCommandTagUpdate(b *testing.B) {
	w := newWriter(io.Discard, 4096)
	w.commandCompleteRuntime(sqlast.KindUpdate, 1, "")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		w.commandCompleteRuntime(sqlast.KindUpdate, int64(i), "")
	}
}

func BenchmarkCommandTagCopy(b *testing.B) {
	w := newWriter(io.Discard, 4096)
	w.commandCompleteCopy(1)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		w.commandCompleteCopy(int64(i))
	}
}
