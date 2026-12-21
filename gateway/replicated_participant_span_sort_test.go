package gateway

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"math"
	"math/rand/v2"
	"runtime"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
)

type testReadSpans []distributedtxn.ReadSpan

func (s testReadSpans) Len() int { return len(s) }

func (s testReadSpans) Range(fn func(distributedtxn.ReadSpan) error) error {
	for _, span := range s {
		if err := fn(span); err != nil {
			return err
		}
	}
	return nil
}

// collectRangeChecks streams spans through a packer of work rows per
// command and returns the commands' checks, cloned.
func collectRangeChecks(t *testing.T, s *ReplicatedShardParticipantStore, snap *Snapshot, g *replicatedParticipantGroup, reads *txnReadLog, spans testReadSpans, owner distributedtxn.ID, written func([]byte, observedKeySnapshot) bool, work int) [][]distributedtxn.RangeCheck {
	t.Helper()
	var commands [][]distributedtxn.RangeCheck
	packer := newRangeCheckPacker(work, func(batch *rangeCheckBatch) error {
		payload, err := batch.encode()
		if err != nil {
			return err
		}
		it, err := distributedtxn.OpenRangeChecks(payload)
		if err != nil {
			return err
		}
		var checks []distributedtxn.RangeCheck
		for it.Next() {
			checks = append(checks, cloneRangeCheck(it.Check()))
		}
		commands = append(commands, checks)
		return nil
	})
	if err := s.streamRangeChecks(snap, ReplicatedRoute{}, g, reads, spans, owner, written, packer); err != nil {
		t.Fatal(err)
	}
	if err := packer.finish(); err != nil {
		t.Fatal(err)
	}
	return commands
}

// verifyRangeCheckCommands checks commands against the rows a transaction
// read: in each span, in order, the checks tile the span exactly and each
// check's digest is that of the rows in its range; every command costs at
// most work rows of apply work, and every command but the last is full
// (within one check's fixed cost), so checks pack by work, not by count.
func verifyRangeCheckCommands(t *testing.T, relation uint16, owner distributedtxn.ID, spans []distributedtxn.ReadSpan, rows map[string][]byte, commands [][]distributedtxn.RangeCheck, work int) {
	t.Helper()
	keys := make([]string, 0, len(rows))
	for k := range rows {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	var checks []distributedtxn.RangeCheck
	for i, cmd := range commands {
		cost := 0
		for _, c := range cmd {
			cost += rangeCheckSeekWork + int(c.Rows.Count)
		}
		if cost > work {
			t.Fatalf("command %d costs %d rows of work, want at most %d", i, cost, work)
		}
		if i < len(commands)-1 && cost <= work-rangeCheckSeekWork-1 {
			t.Fatalf("command %d costs %d rows of work, want a full command of %d", i, cost, work)
		}
		checks = append(checks, cmd...)
	}
	next := 0
	for _, span := range spans {
		after := span.After
		for {
			if next == len(checks) {
				t.Fatalf("span (%q, %q] not covered", span.After, span.Through)
			}
			c := checks[next]
			next++
			if c.Relation != relation || c.Owner != owner || !bytes.Equal(c.After, after) {
				t.Fatalf("check %d = %+v, want relation %d owner %x after %q", next-1, c, relation, owner, after)
			}
			var want distributedtxn.RangeSum
			lo, _ := slices.BinarySearch(keys, string(c.After))
			for _, k := range keys[lo:] {
				if !c.Contains([]byte(k)) {
					if c.Through != nil && k > string(c.Through) {
						break
					}
					continue
				}
				v := rows[k]
				want.AddRow([]byte(k), uint64(len(v)), sha256.Sum256(v))
			}
			if c.Rows != want {
				t.Fatalf("check %d over (%q, %q] holds %d rows, want %d", next-1, c.After, c.Through, c.Rows.Count, want.Count)
			}
			if bytes.Equal(c.Through, span.Through) {
				break
			}
			if span.Through != nil && (c.Through == nil || bytes.Compare(c.Through, span.Through) > 0) {
				t.Fatalf("check %d ends at %q past its span's %q", next-1, c.Through, span.Through)
			}
			after = c.Through
		}
	}
	if next != len(checks) {
		t.Fatalf("%d checks, %d expected", len(checks), next)
	}
}

func cloneRangeCheck(c distributedtxn.RangeCheck) distributedtxn.RangeCheck {
	c.After, c.Through = bytes.Clone(c.After), bytes.Clone(c.Through)
	if len(c.After) == 0 {
		c.After = nil
	}
	if len(c.Through) == 0 {
		c.Through = nil
	}
	return c
}

// TestRangeChecksStreamInBoundedMemory validates spans holding 120,000 read
// rows with a 64 KiB sort run, so the rows go through many spilled runs. The
// checks must equal an in-memory oracle in order and content (written keys
// exempt, rows outside spans ignored, an empty span still checked), and the
// build must allocate a small fraction of the rows' size: it may keep no
// per-row state.
func TestRangeChecksStreamInBoundedMemory(t *testing.T) {
	prev := spanRowSortRunBytes
	spanRowSortRunBytes = 64 << 10
	t.Cleanup(func() { spanRowSortRunBytes = prev })

	const table = "accounts"
	const relation = 7
	s := &ReplicatedShardParticipantStore{scratchDir: t.TempDir()}
	snap := &Snapshot{}
	s.catalogIndex.Store(&replicatedParticipantCatalogIndex{
		generation: snap.Generation(),
		profiles: map[string]replicatedParticipantTableInfo{
			table: {profile: ReplicatedTableProfile{Table: table, Relation: relation}},
		},
	})
	g := &replicatedParticipantGroup{keyIdx: map[string]uint32{}}

	const n = 120_000
	reads := acquireTxnReadLog()
	reads.scratchDir = s.scratchDir
	defer releaseTxnReadLog(reads)
	rows := make(map[string][]byte, n)
	written := make(map[string]bool)
	rng := rand.New(rand.NewPCG(1, 2))
	for _, i := range rng.Perm(n) {
		order := []byte(fmt.Sprintf("k%07d", i))
		value := []byte(fmt.Sprintf("v%d", i*7))
		key := EncodeDistributedOrderedKey(table, order)
		reads.record(key, true, value, replicatedKeyKindUnknown, 1)
		if i%1000 == 3 {
			written[string(key)] = true
			continue
		}
		rows[string(order)] = value
	}
	if reads.spill == nil {
		t.Fatal("read log did not spill")
	}
	spans := testReadSpans{
		{Prefix: EncodeDistributedTablePrefix(table), Through: []byte("k0000999")},
		{Prefix: EncodeDistributedTablePrefix(table), After: []byte("k0001500"), Through: []byte("k0001500\x00")},
		{Prefix: EncodeDistributedTablePrefix(table), After: []byte("k0002000"), Through: []byte("k0090000")},
		{Prefix: EncodeDistributedTablePrefix(table), After: []byte("k0100000")},
	}
	owner := distributedtxn.ID{9}
	isWritten := func(key []byte, _ observedKeySnapshot) bool { return written[string(key)] }

	commands := collectRangeChecks(t, s, snap, g, reads, spans, owner, isWritten, rangeCheckCommandWork)
	verifyRangeCheckCommands(t, relation, owner, spans, rows, commands, rangeCheckCommandWork)

	// Memory: the in-span rows are about 100,000 * (order + digest) bytes;
	// a build that keeps them allocates tens of megabytes.
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	checks := 0
	if err := s.streamRangeChecks(snap, ReplicatedRoute{}, g, reads, spans, owner, isWritten, countingRangeCheckSink{&checks}); err != nil {
		t.Fatal(err)
	}
	runtime.ReadMemStats(&after)
	allocated := after.TotalAlloc - before.TotalAlloc
	t.Logf("%d checks, %d bytes allocated", checks, allocated)
	if limit := uint64(16 * spanRowSortRunBytes); allocated > limit {
		t.Fatalf("range-check build allocated %d bytes, want at most %d (sixteen sort runs)", allocated, limit)
	}
}

// countingRangeCheckSink counts checks and never cuts a span.
type countingRangeCheckSink struct{ n *int }

func (c countingRangeCheckSink) room() int { return math.MaxInt }

func (c countingRangeCheckSink) emit(distributedtxn.RangeCheck, int) error {
	*c.n++
	return nil
}

// TestRangeChecksPackByWorkNotCount: 500 one-row spans and one span of
// 40,000 rows pack into commands by apply work alone. The first command
// carries as many small checks as its work allows (far more than the old
// 64 per command); a check holds far more than 1,024 rows; every command is
// full; and the checks still tile the spans exactly.
func TestRangeChecksPackByWorkNotCount(t *testing.T) {
	const table = "accounts"
	const relation = 7
	s := &ReplicatedShardParticipantStore{scratchDir: t.TempDir()}
	snap := &Snapshot{}
	s.catalogIndex.Store(&replicatedParticipantCatalogIndex{
		generation: snap.Generation(),
		profiles: map[string]replicatedParticipantTableInfo{
			table: {profile: ReplicatedTableProfile{Table: table, Relation: relation}},
		},
	})
	g := &replicatedParticipantGroup{keyIdx: map[string]uint32{}}
	reads := acquireTxnReadLog()
	reads.scratchDir = s.scratchDir
	defer releaseTxnReadLog(reads)
	rows := map[string][]byte{}
	var spans testReadSpans
	prefix := EncodeDistributedTablePrefix(table)
	for i := 0; i < 500; i++ {
		// Disjoint, non-touching spans (a%04d0, a%04d1], one row each.
		order := []byte(fmt.Sprintf("a%04d1", i))
		rows[string(order)] = []byte{byte(i)}
		reads.record(EncodeDistributedOrderedKey(table, order), true, rows[string(order)], replicatedKeyKindUnknown, 1)
		spans = append(spans, distributedtxn.ReadSpan{Prefix: prefix, After: []byte(fmt.Sprintf("a%04d0", i)), Through: order})
	}
	for i := 0; i < 40_000; i++ {
		order := []byte(fmt.Sprintf("b%06d", i))
		rows[string(order)] = []byte(fmt.Sprintf("v%d", i))
		reads.record(EncodeDistributedOrderedKey(table, order), true, rows[string(order)], replicatedKeyKindUnknown, 1)
	}
	spans = append(spans, distributedtxn.ReadSpan{Prefix: prefix, After: []byte("b")})
	owner := distributedtxn.ID{3}
	none := func([]byte, observedKeySnapshot) bool { return false }
	commands := collectRangeChecks(t, s, snap, g, reads, spans, owner, none, rangeCheckCommandWork)
	verifyRangeCheckCommands(t, relation, owner, spans, rows, commands, rangeCheckCommandWork)
	if want := rangeCheckCommandWork / (rangeCheckSeekWork + 1); len(commands[0]) != want {
		t.Fatalf("first command carries %d checks, want %d one-row checks", len(commands[0]), want)
	}
	largest := uint64(0)
	for _, cmd := range commands {
		for _, c := range cmd {
			largest = max(largest, c.Rows.Count)
		}
	}
	if largest <= 1024 {
		t.Fatalf("largest check holds %d rows, want a check sized by the command, past 1,024", largest)
	}
	total := 500*(rangeCheckSeekWork+1) + 40_000
	if want := (total + rangeCheckCommandWork - 1) / (rangeCheckCommandWork - 2*rangeCheckSeekWork); len(commands) > want {
		t.Fatalf("%d commands for %d rows of work, want at most %d", len(commands), total, want)
	}
	t.Logf("%d commands, first with %d checks, largest check %d rows", len(commands), len(commands[0]), largest)
}
