package driver

import (
	"bytes"
	"errors"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store/durable"
)

func journalOverflowFixture(t testing.TB) *JournalCursor {
	if runtime.GOOS == "windows" {
		t.Skip("requires unlink while open")
	}
	var c JournalCursor

	rng := rand.New(rand.NewPCG(45, 34))
	for _, name := range []string{"a.vjc.rjournal", "b.vjc.rjournal"} {
		f, err := os.CreateTemp(t.TempDir(), "*.vjc")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { f.Close() })
		table, err := durable.Create(f, durable.Options{Durability: durable.DurabilitySync, SealedRecoveryJournalBytes: 20 << 20, PortableSealedCapacity: true})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { table.Close() })
		p := table.ImagePosition()
		c.members = append(c.members, journalMember{file: name, table: table, pos: p, generation: table.Generation()})
		doc := make([]byte, 192<<10)
		// Each journal holds just over half the largest image delta, so the
		// pair overflows it whatever its current value is.
		for range storeio.MaxImageDelta/(2*len(doc)) + 2 {
			copy(doc, "{\"x\":\"")
			for j := 6; j < len(doc)-2; j++ {
				doc[j] = 'a' + byte(rng.Uint32()%26)
			}
			copy(doc[len(doc)-2:], "\"}")
			if _, err = table.Put([]byte("row"), doc); err != nil {
				t.Fatal(err)
			}
		}
		t.Log("journal", p.Offset, table.ImagePosition().Offset)
	}
	for i := range c.members {
		m := &c.members[i]
		m.image = &journalImage{split: m.table.TrackImageSplits(), replica: m.pos}
	}
	t.Cleanup(c.Close)
	return &c
}

func TestJournalCursorSpool(t *testing.T) {
	c := journalOverflowFixture(t)
	if err := c.captureGroup(nil); err != nil {
		t.Fatal(err)
	}
	if c.spool == nil || len(c.delta) <= storeio.MaxImageDelta {
		t.Fatal("expected spooled group", len(c.delta))
	}
	rest := c.delta
	for _, m := range c.members {
		name, off, _, raw, err := rest.Take()
		if err != nil || string(name) != m.file || off != m.pos.FileOffset() || uint64(len(raw)) != m.after.Offset-m.pos.Offset {
			t.Fatal(string(name), off, len(raw), err)
		}
	}
	if len(rest) != 0 {
		t.Fatal("trailing bytes")
	}
	want := bytes.Clone(c.delta)
	c.releaseSpool()
	for _, damage := range []bool{true, false} {
		check := groupCheck{want: want}
		discard := new(discardJournalGroup)
		c.SetOverflowWriter(&check)
		if damage {
			c.SetOverflowWriter(discard)
		}
		if !c.pinGroup() || c.stage.disk || c.stage.size > 4096 || c.stage.block == nil {
			t.Fatal("failed to stage oversized journals", c.stage.size)
		}
		if damage {
			if err := c.stage.open(); err != nil {
				t.Fatal(err)
			}
			if _, err := c.stage.file.WriteAt([]byte{want[0] ^ 1}, 0); err != nil {
				t.Fatal(err)
			}
		}
		err := c.writePinned()
		c.releasePins()
		if damage {
			if !errors.Is(err, storeio.ErrJournalGap) || discard.written != len(want) {
				t.Fatal("damaged stage", discard.written, err)
			}
		} else if err != nil || check.written != len(want) {
			t.Fatal("staged retry", err, check.written)
		}
	}
	t.Setenv("TMPDIR", filepath.Join(t.TempDir(), "missing"))
	check := groupCheck{want: want}
	c.SetOverflowWriter(&check)
	if err := c.captureGroupOrPin(nil, true); err != nil || !c.pinned || cap(c.delta) > 64<<10 {
		t.Fatal("unbounded capture", err, cap(c.delta))
	}
	if err := c.writePinned(); err != nil || check.written != len(want) {
		t.Fatal(err, check.written)
	}
	c.releasePins()
	check.written = 0
	c.emptyCut = true // Simulate a previous structural cut.
	if err := c.captureGroup(nil); err != nil || c.emptyCut || check.written != len(want) || len(c.delta) != 0 || c.spool != nil {
		t.Fatal(err, check.written, len(want))
	}
	c.pending = len(c.members)
	c.Advance()
	if c.spool != nil || len(c.delta) != 0 {
		t.Fatal("retained spool")
	}
}

type groupCheck struct {
	want    []byte
	written int
}

func (g *groupCheck) BeginGroup(n int, prefix []byte) error {
	if n != len(g.want) {
		return errors.New("wrong group length")
	}
	return g.WriteGroup(prefix)
}
func (g *groupCheck) WriteGroup(b []byte) error {
	if !bytes.HasPrefix(g.want[g.written:], b) {
		return errors.New("direct journal differs from spool")
	}
	g.written += len(b)
	return nil
}

type discardJournalGroup struct{ written int }

func (g *discardJournalGroup) BeginGroup(n int, prefix []byte) error {
	g.written = len(prefix)
	return nil
}
func (g *discardJournalGroup) WriteGroup(raw []byte) error { g.written += len(raw); return nil }

func TestJournalStageDecisions(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("requires unlink while open")
	}
	var c JournalCursor
	defer c.releasePins()
	entries := bytes.Repeat([]byte{5}, 257)
	if err := c.freezeBytes(entries); err != nil {
		t.Fatal(err)
	}
	prefix := bytes.Repeat([]byte{8}, 96<<10)
	if err := c.stage.saveDecisions(prefix); err != nil {
		t.Fatal(err)
	}
	out := make([]byte, len(prefix))
	if err := c.stage.restoreDecisions(out); err != nil || !bytes.Equal(prefix, out) {
		t.Fatal(err)
	}
	if _, err := c.stage.file.WriteAt([]byte{0}, int64(len(entries))); err != nil {
		t.Fatal(err)
	}
	if !errors.Is(c.stage.restoreDecisions(out), storeio.ErrJournalGap) {
		t.Fatal("accepted corrupt decisions")
	}
}

func BenchmarkJournalOverflowReplay(b *testing.B) {
	c := journalOverflowFixture(b)
	var sink discardJournalGroup
	c.SetOverflowWriter(&sink)
	for _, mode := range []string{"direct", "stage-only", "stage-and-replay", "full"} {
		b.Run(mode, func(b *testing.B) {
			run := func() {
				if mode == "direct" {
					if err := c.captureDirect(nil); err != nil {
						b.Fatal(err)
					}
					return
				}
				if mode == "full" {
					if err := c.captureGroupOrPin(nil, true); err != nil || !c.pinned {
						b.Fatal("overflow failed", err)
					}
				} else if !c.pinGroup() {
					b.Fatal("stage failed")
				}
				if mode != "stage-only" {
					if err := c.writePinned(); err != nil {
						b.Fatal(err)
					}
				}
				c.releasePins()
			}
			run()
			runtime.GC()
			runtime.GC()
			b.ReportAllocs()
			for b.Loop() {
				run()
			}
		})
	}
}

func TestJournalStageBeyondFrame(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("requires unlink while open")
	}
	var c JournalCursor
	defer c.releasePins()
	var sink discardJournalGroup
	c.SetOverflowWriter(&sink)
	block := bytes.Repeat([]byte{7}, 64<<10)
	for c.stage.size <= storeio.MaxImageDelta {
		if err := c.freezeBytes(block); err != nil {
			t.Fatal(err)
		}
	}
	if !c.stage.disk || c.stage.block != nil {
		t.Fatal("overflow retained memory")
	}
	var sum uint32
	for _, span := range [][2]int{{0, 123}, {123, c.stage.size}} {
		if err := c.replayStage(span[0], span[1], &sum); err != nil {
			t.Fatal(err)
		}
	}
	if sum != c.stage.checksum || sink.written != c.stage.size {
		t.Fatal("incomplete spill replay")
	}
}

func TestJournalRangeRetryBudget(t *testing.T) {
	var split storeio.ImageSplit
	im := journalImage{split: &split}
	c := JournalCursor{members: []journalMember{{image: &im}}}
	for _, pending := range []int{0, 1, 0} {
		if im.rangeError(os.ErrClosed) != os.ErrClosed {
			t.Fatal("masked output failure")
		}
		if im.rangeError(storeio.ErrImageReused) != storeio.ErrImageReused {
			t.Fatal("missing first retry")
		}
		c.releasePins()
		if im.rangeError(storeio.ErrImageReused) != storeio.ErrJournalGap {
			t.Fatal("unbounded retry")
		}
		c.pending = pending
		c.Advance()
	}
}
