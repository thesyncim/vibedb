package driver

import (
	"math/rand/v2"
	"os"
	"runtime"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store/durable"
)

func TestJournalCursorSpool(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("requires unlink while open")
	}
	var c JournalCursor
	defer c.Close()
	rng := rand.New(rand.NewPCG(45, 34))
	for _, name := range []string{"a.vjc.rjournal", "b.vjc.rjournal"} {
		f, err := os.CreateTemp(t.TempDir(), "*.vjc")
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		table, err := durable.Create(f, durable.Options{Durability: durable.DurabilitySync, SealedRecoveryJournalBytes: 20 << 20, PortableSealedCapacity: true})
		if err != nil {
			t.Fatal(err)
		}
		defer table.Close()
		p := table.ImagePosition()
		c.members = append(c.members, journalMember{file: name, table: table, pos: p, generation: table.Generation()})
		doc := make([]byte, 192<<10)
		for range 64 {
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
	c.pending = len(c.members)
	c.Advance()
	if c.spool != nil || c.delta != nil {
		t.Fatal("retained spool")
	}
}
