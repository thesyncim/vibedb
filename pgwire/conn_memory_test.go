package pgwire

import (
	"math"
	"testing"

	"github.com/thesyncim/vibedb/internal/nodemem"
	"github.com/thesyncim/vibedb/internal/resourceguard"
)

func TestConnectionMemoryShareEnforced(t *testing.T) {
	// 10% of 5600 KiB = 560 KiB -> fits exactly 2 sessions (2 * 256 KiB = 512 KiB),
	// and refuses the 3rd with SQLSTATE 53200.
	prev := nodemem.Installed()
	ledger := nodemem.NewLedger(nodemem.PlanFor(5600 << 10))
	nodemem.Install(ledger)
	defer nodemem.Install(prev)

	srv, err := NewServer(testDatabase(t, "connmem", nil), Options{Auth: Trust(), Database: "test"})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	c1 := dial(t, srv)
	c1.startup(map[string]string{"user": "user", "database": "test"})

	c2 := dial(t, srv)
	c2.startup(map[string]string{"user": "user", "database": "test"})

	if got := ledger.Connections.Used(); got != 2*SessionBaseBytes {
		t.Fatalf("Connections.Used() = %d, want %d", got, 2*SessionBaseBytes)
	}

	// 3rd connection must be rejected with SQLSTATE 53200 (out_of_memory).
	c3 := dial(t, srv)
	c3.sendStartup(map[string]string{"user": "user", "database": "test"})
	msg := c3.recv()
	if msg.tag != msgErrorResponse {
		t.Fatalf("3rd connection got tag %q, want ErrorResponse", msg.tag)
	}
	if code := errorFields(msg.body)['C']; code != sqlstateOutOfMemory {
		t.Fatalf("3rd connection SQLSTATE = %q, want %q", code, sqlstateOutOfMemory)
	}
	if ledger.Connections.Refused() == 0 {
		t.Fatal("expected Connections.Refused() > 0")
	}

	c1.terminate()
	c2.terminate()
	srv.Close()
	if got := ledger.Connections.Used(); got != 0 {
		t.Fatalf("Connections.Used() after Close = %d, want 0 (leak)", got)
	}
}

func TestCopyFromDiskWatermarkCheck(t *testing.T) {
	srv, err := NewServer(testDatabase(t, "copydisk", nil), Options{Auth: Trust(), Database: "test"})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	c := dial(t, srv)
	c.startup(map[string]string{"user": "user", "database": "test"})
	requireWireOK(t, c.query("CREATE TABLE copy_disk (id INTEGER PRIMARY KEY, v TEXT)"))
	requireWireOK(t, c.query("SET vibedb.copy_chunk_rows = 2"))

	guard := resourceguard.New(resourceguard.Options{
		DiskPath:         t.TempDir(),
		MinFreeDiskBytes: math.MaxUint64,
	})
	guard.Refresh()
	prev := resourceguard.InstalledGuard()
	resourceguard.InstallGuard(guard)
	defer resourceguard.InstallGuard(prev)

	c.send(msgQuery, append([]byte("COPY copy_disk (id, v) FROM STDIN"), 0))
	if tag := c.recv().tag; tag != msgCopyInResponse {
		t.Fatalf("COPY start tag = %q, want CopyInResponse", tag)
	}
	c.send(msgCopyData, []byte("1\ta\n2\tb\n3\tc\n"))
	c.send(msgCopyDone, nil)
	msgs := c.until(msgReadyForQuery)
	var gotCode string
	for _, m := range msgs {
		if m.tag == msgErrorResponse {
			gotCode = errorFields(m.body)['C']
		}
	}
	if gotCode != sqlstateDiskFull {
		t.Fatalf("COPY disk watermark SQLSTATE = %q, want %q", gotCode, sqlstateDiskFull)
	}
}
