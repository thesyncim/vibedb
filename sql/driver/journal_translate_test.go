package driver

import (
	"bytes"
	stdsql "database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store/durable"
)

func splitGroupFixture(t testing.TB) *JournalCursor { return splitGroupWidth(t, 1) }
func splitGroupWidth(t testing.TB, width int) *JournalCursor {
	t.Helper()
	ctx := t.Context()
	s := pagedProcedureSession(t, true, 0)
	run := func(query string) {
		if _, err := s.Exec(ctx, query); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range []string{"left_items", "right_items"} {
		run("CREATE TABLE " + name + " (id BIGINT PRIMARY KEY, kind TEXT NOT NULL) USING columnar")
	}
	pair := func(id int) {
		if err := s.Begin(ctx, TxOptions{}); err != nil {
			t.Fatal(err)
		}
		for _, name := range []string{"left_items", "right_items"} {
			run(fmt.Sprintf("INSERT INTO %s (id,kind) VALUES (%d,'a')", name, id))
		}
		if err := s.Commit(ctx); err != nil {
			t.Fatal(err)
		}
	}
	pair(-1)
	var c JournalCursor
	if err := c.Stage(ctx, s, filepath.Join(t.TempDir(), "copy.vdb")); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	for _, name := range []string{"left_items", "right_items"} {
		value := strings.Repeat("a", width)
		for base := 0; base < 4608; base += 512 {
			var q strings.Builder
			fmt.Fprintf(&q, "INSERT INTO %s (id,kind) VALUES ", name)
			for i := range 512 {
				if i != 0 {
					q.WriteByte(',')
				}
				fmt.Fprintf(&q, "(%d,'%s')", base+i, value)
			}
			run(q.String())
		}
	}
	pair(5000)
	pair(5001)
	return &c
}

func TestDirectSplitDecisions(t *testing.T) {
	c := splitGroupFixture(t)
	err := c.db.txnLog.WithJournalCut(t.Context(), c.order, func(m *storeio.TxnMarker) error {
		if err := c.capturePrefix(m); err != nil {
			return err
		}
		original := bytes.Clone(c.delta)
		if err := c.captureEntries(nil, false); err != nil {
			return err
		}
		if bytes.HasPrefix(c.delta, original) {
			t.Fatal("no decision rewrite")
		}
		buffered := bytes.Clone(c.delta)
		want, err := spooledReference(c, m)
		if err != nil {
			return err
		}
		// A direct frame splits long appends into record-aligned entries.
		// Require identical decision and growth headers, offsets and data.
		if err := compareJournalFrames(buffered, want); err != nil {
			return err
		}
		t.Setenv("TMPDIR", filepath.Join(t.TempDir(), "missing"))
		for range 2 {
			if err := c.capturePrefix(m); err != nil {
				return err
			}
			check := groupCheck{want: want}
			c.SetOverflowWriter(&check)
			if err := c.captureDirect(m); err != nil {
				return err
			}
			if check.written != len(want) {
				t.Fatal(check.written, len(want))
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestColumnarDecisionFault(t *testing.T) {
	for _, layout := range []string{"", " USING columnar"} {
		t.Run("second"+layout, func(t *testing.T) {
			db := openTestDB(t)
			for _, q := range []string{"CREATE TABLE a (id BIGINT PRIMARY KEY) USING columnar", "CREATE TABLE b (id BIGINT PRIMARY KEY)" + layout} {
				if _, err := db.Exec(q); err != nil {
					t.Fatal(err)
				}
			}
			storeio.ProgramTxnMarkerCreateFault(storeio.TxnMarkerFaultPlan{Phase: storeio.TxnMarkerFaultCreateFileSync})
			defer storeio.ProgramTxnMarkerCreateFault(storeio.TxnMarkerFaultPlan{})
			tx, err := db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			for _, q := range []string{"INSERT INTO a (id) VALUES (1)", "INSERT INTO b (id) VALUES (1)"} {
				if _, err := tx.Exec(q); err != nil {
					t.Fatal(err)
				}
			}
			if err := tx.Commit(); err == nil || !storeio.TxnMarkerCreateFaulted() {
				t.Fatal("missing decision fault", err)
			}
			assertTableCount(t, db, "a", 0)
			assertTableCount(t, db, "b", 0)
		})
	}
}

func BenchmarkDirectSplitCapture(b *testing.B) {
	c := splitGroupFixture(b)
	err := c.db.txnLog.WithJournalCut(b.Context(), c.order, func(m *storeio.TxnMarker) error {
		want, err := spooledReference(c, m)
		if err != nil {
			return err
		}
		check := groupCheck{want: want}
		c.SetOverflowWriter(&check)
		capture := func() error {
			check.written = 0
			if err := c.capturePrefix(m); err != nil {
				return err
			}
			return c.captureDirect(m)
		}
		if err := capture(); err != nil {
			return err
		}
		b.SetBytes(int64(len(check.want)))
		b.ReportAllocs()
		for b.Loop() {
			if err := capture(); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		b.Fatal(err)
	}
}

func TestColumnarDecisionSyncReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "catalog.vdb")
	core, err := openDatabase(path)
	if err != nil {
		t.Fatal(err)
	}
	defer core.close()
	db := stdsql.OpenDB(&dbConnector{db: core})
	defer db.Close()
	for _, q := range []string{"CREATE TABLE a (id BIGINT PRIMARY KEY) USING columnar", "CREATE TABLE b (id BIGINT PRIMARY KEY)", "INSERT INTO a (id) VALUES (0)", "INSERT INTO b (id) VALUES (0)", "CREATE TABLE idle (id BIGINT PRIMARY KEY)", "INSERT INTO idle (id) VALUES (0)"} {
		if _, err := db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	var fault *storeio.FaultTxnMarker
	setDatabaseTxnAfterMintHook(t, func(log *durable.TxnLog) {
		fault = storeio.NewFaultTxnMarker(txnLogMarker(log))
		fault.Program(storeio.TxnMarkerFaultPlan{Phase: storeio.TxnMarkerFaultSyncError})
	})
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	for _, q := range []string{"INSERT INTO a (id) VALUES (1)", "INSERT INTO b (id) VALUES (1)"} {
		if _, err := tx.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	if err = tx.Commit(); !errors.Is(err, durable.ErrCommitOutcomeUnknown) || fault == nil || !fault.Faulted() {
		t.Fatal("missing decision sync failure", err)
	}
	if _, err = db.Exec("INSERT INTO a (id) VALUES (2)"); !errors.Is(err, durable.ErrCommitOutcomeUnknown) {
		t.Fatal("unfenced write", err)
	}
	if _, err = db.Exec("INSERT INTO idle (id) VALUES (2)"); !errors.Is(err, durable.ErrCommitOutcomeUnknown) {
		t.Fatal("unfenced nonparticipant", err)
	}
	db.Close()
	core.close()
	reopened, err := stdsql.Open("vibedb", path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	var count int
	if err = reopened.QueryRow("SELECT COUNT(*) FROM a").Scan(&count); err != nil || count < 1 || count > 2 {
		t.Fatal(count, err)
	}
	assertTableCount(t, reopened, "b", count)
	assertTableCount(t, reopened, "idle", 1)
}

func TestColumnarMixedMutationOneGeneration(t *testing.T) {
	s := pagedProcedureSession(t, true, 0)
	ctx := t.Context()
	run := func(query string) {
		if _, err := s.Exec(ctx, query); err != nil {
			t.Fatal(err)
		}
	}
	run("CREATE TABLE moves (id BIGINT PRIMARY KEY) USING columnar")
	run("INSERT INTO moves (id) VALUES (1)")
	table := s.conn.db.tables.get("moves").collection
	before := table.Generation()
	if err := s.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	run("DELETE FROM moves WHERE id=1")
	run("INSERT INTO moves (id) VALUES (2)")
	if err := s.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if got := table.Generation(); got != before+1 {
		t.Fatalf("generation %d -> %d", before, got)
	}
	rows, err := s.Query(ctx, "SELECT id FROM moves")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	if !rows.Next() {
		t.Fatal("missing replacement")
	}
	if id, ok := rows.Cell(0).Int64(); !ok || id != 2 || rows.Next() {
		t.Fatal(id, ok)
	}
}

// Includes statement execution and durable commit. Warm both tables and
// the decision log before the timed loop.
func BenchmarkColumnarPairCommit(b *testing.B) {
	s := pagedProcedureSession(b, true, 0)
	ctx := b.Context()
	for _, q := range []string{"CREATE TABLE first_col (id BIGINT PRIMARY KEY) USING columnar", "CREATE TABLE second_col (id BIGINT PRIMARY KEY) USING columnar"} {
		if _, err := s.Exec(ctx, q); err != nil {
			b.Fatal(err)
		}
	}
	insert := func(id int64) {
		if err := s.Begin(ctx, TxOptions{}); err != nil {
			b.Fatal(err)
		}
		for _, q := range []string{"INSERT INTO first_col (id) VALUES (?)", "INSERT INTO second_col (id) VALUES (?)"} {
			if _, err := s.Exec(ctx, q, id); err != nil {
				b.Fatal(err)
			}
		}
		if err := s.Commit(ctx); err != nil {
			b.Fatal(err)
		}
	}
	var id int64
	insert(id)
	b.ReportAllocs()
	for b.Loop() {
		id++
		insert(id)
	}
}

func BenchmarkColumnarCommitOnly(b *testing.B) {
	benchmarkColumnarCommitOnly(b, 0)
}

func BenchmarkColumnarCommitWideCatalog(b *testing.B) {
	benchmarkColumnarCommitOnly(b, 12)
}

func benchmarkColumnarCommitOnly(b *testing.B, unrelated int) {
	s := pagedProcedureSession(b, true, 0)
	ctx := b.Context()
	for _, q := range []string{"CREATE TABLE untouched_col (id BIGINT PRIMARY KEY) USING columnar", "CREATE TABLE first_col (id BIGINT PRIMARY KEY) USING columnar", "CREATE TABLE second_col (id BIGINT PRIMARY KEY) USING columnar"} {
		if _, err := s.Exec(ctx, q); err != nil {
			b.Fatal(err)
		}
	}
	for i := range unrelated {
		for _, q := range []string{"CREATE TABLE spare_%d (id BIGINT PRIMARY KEY) USING columnar", "INSERT INTO spare_%d VALUES (1)"} {
			if _, err := s.Exec(ctx, fmt.Sprintf(q, i)); err != nil {
				b.Fatal(err)
			}
		}
	}
	stage := func(id int64) {
		if err := s.Begin(ctx, TxOptions{}); err != nil {
			b.Fatal(err)
		}
		for _, q := range []string{"INSERT INTO first_col (id) VALUES (?)", "INSERT INTO second_col (id) VALUES (?)"} {
			if _, err := s.Exec(ctx, q, id); err != nil {
				b.Fatal(err)
			}
		}
	}
	stage(0)
	if err := s.Commit(ctx); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	var id int64
	for b.Loop() {
		b.StopTimer()
		id++
		stage(id)
		b.StartTimer()
		if err := s.Commit(ctx); err != nil {
			b.Fatal(err)
		}
	}
}

func TestColumnarAcknowledgedCheckpointInGroup(t *testing.T) {
	testAcknowledgedCheckpointInGroup(t, " USING columnar")
}

func TestRowAcknowledgedCheckpointInGroup(t *testing.T) {
	testAcknowledgedCheckpointInGroup(t, "")
}

func testAcknowledgedCheckpointInGroup(t *testing.T, layout string) {
	ctx := t.Context()
	s := pagedProcedureSession(t, true, 0)
	exec := func(q string) {
		t.Helper()
		if _, err := s.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	exec("CREATE TABLE left_items (id BIGINT PRIMARY KEY)" + layout)
	exec("CREATE TABLE right_items (id BIGINT PRIMARY KEY) USING columnar")
	var c JournalCursor
	if err := c.Stage(ctx, s, filepath.Join(t.TempDir(), "copy.vdb")); err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	read := func() {
		t.Helper()
		_, _, data, err := c.ReadCut(ctx)
		if err != nil || len(data) == 0 {
			t.Fatalf("missing incremental cut: %v", err)
		}
		c.Advance()
	}
	exec("INSERT INTO left_items (id) VALUES (1)")
	read()
	var left *journalMember
	for i := range c.members {
		if c.members[i].table == c.db.tables.get("left_items").collection {
			left = &c.members[i]
		}
	}
	if left == nil || left.pos.Offset == 0 {
		t.Fatal("no left journal")
	}
	before := left.image.replica
	if err := left.table.Flush(); err != nil {
		t.Fatal(err)
	}
	if left.table.ImagePosition().Offset != 0 {
		t.Fatal("checkpoint did not recycle")
	}
	exec("INSERT INTO right_items (id) VALUES (1)")
	read()
	if left.pos.Offset != 0 || left.image.replica != before {
		t.Fatal("checkpoint advanced the replica")
	}
	exec("INSERT INTO left_items (id) VALUES (2)")
	read()
	if left.image.replica.Sequence != before.Sequence+1 {
		t.Fatal("lost subsequent mutation")
	}
}

// A caller-owned changing scalar avoids boxing the id at each Exec.
// Keep the original value benchmark to expose both caller costs.
func BenchmarkColumnarPairBound(b *testing.B) {
	s := pagedProcedureSession(b, true, 0)
	ctx := b.Context()
	for _, q := range []string{"CREATE TABLE first_col (id BIGINT PRIMARY KEY) USING columnar", "CREATE TABLE second_col (id BIGINT PRIMARY KEY) USING columnar"} {
		if _, err := s.Exec(ctx, q); err != nil {
			b.Fatal(err)
		}
	}
	id := int64(10000)
	insert := func() {
		id++
		if err := s.Begin(ctx, TxOptions{}); err != nil {
			b.Fatal(err)
		}
		for _, q := range []string{"INSERT INTO first_col (id) VALUES (?)", "INSERT INTO second_col (id) VALUES (?)"} {
			if _, err := s.Exec(ctx, q, &id); err != nil {
				b.Fatal(err)
			}
		}
		if err := s.Commit(ctx); err != nil {
			b.Fatal(err)
		}
	}
	insert()
	b.ReportAllocs()
	for b.Loop() {
		insert()
	}
}

// The fast reader acknowledges the first row before Flush. The next two
// writes straddle that checkpoint and must land at contiguous mirror offsets.
func TestRowJournalCheckpointPending(t *testing.T) {
	ctx := t.Context()
	s := pagedProcedureSession(t, true, 0)
	exec := func(q string) {
		t.Helper()
		if _, err := s.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	var c JournalCursor
	if err := c.Stage(ctx, s, filepath.Join(t.TempDir(), "copy.vdb")); err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	m := &c.members[0]
	exec("INSERT INTO cursor_input (id) VALUES (1)")
	name, off, b, err := c.Read(ctx)
	if err != nil || name != m.file || off != m.pos.FileOffset() || len(b) == 0 {
		t.Fatal(name, off, len(b), err)
	}
	c.Advance()
	exec("INSERT INTO cursor_input (id) VALUES (2)")
	if err := m.table.Flush(); err != nil {
		t.Fatal(err)
	}
	if m.table.ImagePosition().Offset != 0 {
		t.Fatal("expected journal recycle")
	}
	exec("INSERT INTO cursor_input (id) VALUES (3)")
	for i := 3; i <= 5; i++ {
		if i == 4 {
			exec("INSERT INTO cursor_input (id) VALUES (4)")
			exec("INSERT INTO cursor_input (id) VALUES (5)")
		}
		before := m.image.replica
		name, off, b, err = c.Read(ctx)
		if err != nil || len(b) == 0 {
			t.Fatal(name, len(b), err)
		}
		raw := b
		want := 1
		if i == 3 {
			// Only the frame crossing the checkpoint carries the retained prefix.
			if name != "" || off != 0 {
				t.Fatal(name, off)
			}
			d := storeio.ImageDelta(b)
			file, at, _, data, e := d.Take()
			if e != nil || string(file) != m.file || at != before.FileOffset() || len(d) != 0 {
				t.Fatal(string(file), at, len(d), e)
			}
			raw = data
			want = 2
		} else if name != m.file || off != before.FileOffset() || off == m.pos.FileOffset() {
			t.Fatal("wrong standalone destination", name, off, m.pos.FileOffset())
		}
		var decoder storeio.ImageDecoder
		rows, err := decoder.ImageRows(nil, before.Header, raw, storeio.TxnMarkerHeader{}, nil)
		if err != nil || len(rows) != want {
			t.Fatal(len(rows), err)
		}
		c.Advance()
		if m.image.replica.Offset != before.Offset+uint64(len(raw)) {
			t.Fatal("mirror offset drift")
		}
	}
}

func TestColumnarCascadeDecisionFault(t *testing.T) {
	for _, layout := range []string{"", " USING columnar"} {
		t.Run("parent"+layout, func(t *testing.T) {
			db, path := openFKTestDB(t)
			for _, q := range []string{
				"CREATE TABLE parents (id BIGINT PRIMARY KEY)" + layout,
				"CREATE TABLE children (id BIGINT PRIMARY KEY, parent_id BIGINT REFERENCES parents(id) ON DELETE CASCADE) USING columnar",
				"INSERT INTO parents (id) VALUES (1)",
				"INSERT INTO children (id,parent_id) VALUES (2,1)",
			} {
				if _, err := db.Exec(q); err != nil {
					t.Fatal(q, err)
				}
			}
			storeio.ProgramTxnMarkerCreateFault(storeio.TxnMarkerFaultPlan{Phase: storeio.TxnMarkerFaultCreateFileSync})
			defer storeio.ProgramTxnMarkerCreateFault(storeio.TxnMarkerFaultPlan{})
			_, err := db.Exec("DELETE FROM parents WHERE id=1")
			if err == nil || !storeio.TxnMarkerCreateFaulted() {
				t.Fatalf("expected decision failure, got %v", err)
			}
			assertTableCount(t, db, "parents", 1)
			assertTableCount(t, db, "children", 1)
			storeio.ProgramTxnMarkerCreateFault(storeio.TxnMarkerFaultPlan{})
			if err = db.Close(); err != nil {
				t.Fatal(err)
			}
			for _, want := range []int{1, 0} {
				reopened, err := stdsql.Open("vibedb", path)
				if err != nil {
					t.Fatal(err)
				}
				assertTableCount(t, reopened, "parents", want)
				assertTableCount(t, reopened, "children", want)
				if want == 1 {
					mustExecFK(t, reopened, "DELETE FROM parents WHERE id=1")
				}
				if err = reopened.Close(); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkColumnarCascadeDecision(b *testing.B) {
	s := pagedProcedureSession(b, true, 0)
	ctx := b.Context()
	exec := func(q string) {
		if _, err := s.Exec(ctx, q); err != nil {
			b.Fatal(err)
		}
	}
	exec("CREATE TABLE parents (id BIGINT PRIMARY KEY)")
	exec("CREATE TABLE children (id BIGINT PRIMARY KEY, parent_id BIGINT REFERENCES parents(id) ON DELETE CASCADE) USING columnar")
	b.ReportAllocs()
	for b.Loop() {
		b.StopTimer()
		exec("INSERT INTO parents (id) VALUES (1)")
		exec("INSERT INTO children (id,parent_id) VALUES (2,1)")
		b.StartTimer()
		exec("DELETE FROM parents WHERE id=1")
	}
}

func TestJournalCursorEmptyGroup(t *testing.T) {
	ctx := t.Context()
	s := pagedProcedureSession(t, true, 0)
	if _, err := s.Exec(ctx, "CREATE TABLE items (id BIGINT PRIMARY KEY, kind TEXT NOT NULL) USING columnar"); err != nil {
		t.Fatal(err)
	}
	var c JournalCursor
	if err := c.Stage(ctx, s, filepath.Join(t.TempDir(), "copy.vdb")); err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, _, raw, err := c.readGroup(ctx); err != nil || len(raw) != 0 || c.pending >= 0 {
		t.Fatal(err, len(raw), c.pending)
	}
	if _, err := s.Exec(ctx, "INSERT INTO items VALUES (1,'a')"); err != nil {
		t.Fatal(err)
	}
	if _, _, raw, err := c.ReadCut(ctx); err != nil || len(raw) == 0 || c.pending < 0 {
		t.Fatal(err, len(raw), c.pending)
	}
	c.Advance()
	if _, _, raw, err := c.Read(ctx); err != nil || len(raw) != 0 {
		t.Fatal(err, len(raw))
	}
}

type captureGroupBytes []byte

func (g *captureGroupBytes) BeginGroup(n int, prefix []byte) error {
	*g = append((*g)[:0], prefix...)
	return nil
}
func (g *captureGroupBytes) WriteGroup(raw []byte) error {
	*g = append(*g, raw...)
	return nil
}

func TestPinnedGroupMatchesDirect(t *testing.T) {
	c := splitGroupWidth(t, 1024)
	var want captureGroupBytes
	c.SetOverflowWriter(&want)
	err := c.db.txnLog.WithJournalCut(t.Context(), c.order, func(m *storeio.TxnMarker) error {
		if err := c.capturePrefix(m); err != nil {
			return err
		}
		return c.captureDirect(m)
	})
	if err != nil {
		t.Fatal(err)
	}
	for i := range 2 {
		err = c.db.txnLog.WithJournalCut(t.Context(), c.order, func(m *storeio.TxnMarker) error {
			if err := c.capturePrefix(m); err != nil {
				return err
			}
			if !c.pinGroup() {
				t.Fatal("expected pinned group")
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		check := groupCheck{want: want}
		if i == 0 {
			check.want = bytes.Clone(want)
			check.want[len(want)-1] ^= 1
		}
		c.SetOverflowWriter(&check)
		err = c.writePinned()
		c.releasePins()
		if i == 0 && err == nil || i == 1 && (err != nil || check.written != len(want)) {
			t.Fatal(i, err, check.written, len(want))
		}
	}
}

func BenchmarkJournalGroupReplay(b *testing.B) {
	c := splitGroupWidth(b, 1024)
	var w captureGroupBytes
	c.SetOverflowWriter(&w)
	for _, mode := range []string{"locked", "pin-only", "pin-and-replay"} {
		b.Run(mode, func(b *testing.B) {
			ctx := b.Context()
			capture := func(m *storeio.TxnMarker) error {
				if err := c.capturePrefix(m); err != nil {
					return err
				}
				if mode == "locked" {
					return c.captureDirect(m)
				}
				if !c.pinGroup() {
					b.Fatal("expected pinned group")
				}
				return nil
			}
			run := func() {
				if err := c.db.txnLog.WithJournalCut(ctx, c.order, capture); err != nil {
					b.Fatal(err)
				}
				if mode != "locked" {
					var err error
					if mode != "pin-only" {
						err = c.writePinned()
					}
					c.releasePins()
					if err != nil {
						b.Fatal(err)
					}
				}
			}
			run()
			b.ReportAllocs()
			if mode != "pin-only" {
				b.SetBytes(int64(len(w)))
			}
			for b.Loop() {
				run()
			}
		})
	}
}

func spooledReference(c *JournalCursor, m *storeio.TxnMarker) ([]byte, error) {
	if err := c.capturePrefix(m); err != nil {
		return nil, err
	}
	spool, err := storeio.NewImageSpool()
	if err != nil {
		return nil, err
	}
	defer spool.Close()
	if err := c.captureEntries(spool, false); err != nil {
		return nil, err
	}
	raw := bytes.Clone(c.delta)
	c.delta = nil
	return raw, nil
}
func compareJournalFrames(whole, stream storeio.ImageDelta) error {
	for len(whole) > 0 {
		name, off, size, data, err := whole.Take()
		if err != nil {
			return err
		}
		for len(data) > 0 {
			key, start, growth, part, err := stream.Take()
			if err != nil || !bytes.Equal(key, name) || start != off || growth != size || len(part) == 0 || !bytes.HasPrefix(data, part) || (size != 0 || string(name) == "txn.vtm") && len(part) != len(data) {
				return errors.New("streamed journal differs from buffered cut")
			}
			off += uint64(len(part))
			data = data[len(part):]
		}
	}
	if len(stream) != 0 {
		return errors.New("extra streamed entries")
	}
	return nil
}
