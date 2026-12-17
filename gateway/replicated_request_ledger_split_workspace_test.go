package gateway

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/routegate"
)

func TestRequestLedgerSplitWorkspace(t *testing.T) {
	if !catalogDurabilitySupported() {
		t.Skip("requires exclusive directory lock")
	}
	base, p := splitLedgerFixture(t)
	ws := RequestLedgerSplitWorkspace{Directory: filepath.Join(t.TempDir(), "split"), Key: [32]byte{1}}
	var first ledgerWorkspace
	if _, err := first.open(t.Context(), &ws, base, p); err != nil {
		_ = first.close()
		t.Fatal(err)
	}
	for i, table := range first.tables {
		if _, err := table.Put([]byte("row"), []byte{byte(i)}); err != nil {
			t.Fatal(err)
		}
	}
	var other ledgerWorkspace
	if _, err := other.open(t.Context(), &ws, base, p); !errors.Is(err, ErrGatewayIssuerStoreInUse) {
		t.Fatal("concurrent owner", err)
	}
	if err := first.close(); err != nil {
		t.Fatal(err)
	}
	open := func(ws RequestLedgerSplitWorkspace, plan RequestLedgerSplit, base *Snapshot) error {
		var w ledgerWorkspace
		got, err := w.open(t.Context(), &ws, base, plan)
		defer w.close()
		if err != nil {
			return err
		}
		if got.Epoch != p.Epoch || got.Parent != p.Parent || !sameReplicatedCatalogRoute(got.Left.Route, p.Left.Route) {
			t.Fatal("changed plan")
		}
		if !got.published(base) {
			for i, table := range w.tables {
				raw, found, err := table.AppendRaw(nil, []byte("row"))
				if err != nil || !found || len(raw) != 1 || raw[0] != byte(i) {
					t.Fatal("lost table", i, err)
				}
			}
		}
		return nil
	}
	if err := open(ws, RequestLedgerSplit{}, base); err != nil {
		t.Fatal(err)
	}
	bad := ws
	bad.Key[1]++
	if err := open(bad, p, base); err == nil {
		t.Fatal("wrong key")
	}
	q := p
	q.Epoch++
	if err := open(ws, q, base); err == nil {
		t.Fatal("changed epoch")
	}
	tr, err := p.prepare(base)
	if err != nil {
		t.Fatal(err)
	}
	if err = open(ws, RequestLedgerSplit{}, tr.next); err != nil {
		t.Fatal(err)
	}
	if err = os.Remove(filepath.Join(ws.Directory, "left.vdb")); err != nil {
		t.Fatal(err)
	}
	if err = open(ws, p, base); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("replaced lost stage", err)
	}
}

func TestRequestLedgerSplitFrozenTakeover(t *testing.T) {
	c, tr := splitControllerFixture(t)
	c.Session = nil
	if err := c.validateTransferAt(&tr, false); err == nil {
		t.Fatal("missing topology session before freeze")
	}
	if err := c.validateTransferAt(&tr, true); err != nil {
		t.Fatal(err)
	}
}

func BenchmarkRequestLedgerSplitPlanRecovery(b *testing.B) {
	base, p := splitLedgerFixture(b)
	t, err := p.prepare(base)
	if err != nil {
		b.Fatal(err)
	}
	key := [32]byte{3}
	frame := encodeSplitPlan(p, &t, key)
	b.ReportAllocs()
	for b.Loop() {
		if _, err = decodeSplitPlan(base, &frame, key); err != nil {
			b.Fatal(err)
		}
	}
}

func TestRequestLedgerSplitWorkspaceInterruptedProvision(t *testing.T) {
	if !catalogDurabilitySupported() {
		t.Skip("requires exclusive directory lock")
	}
	base, p := splitLedgerFixture(t)
	tr, err := p.prepare(base)
	if err != nil {
		t.Fatal(err)
	}
	if frozen, err := tr.frozenSource(routegate.Status{Epoch: p.Epoch, ActivePins: 1, HeldTransactions: 1}); frozen || err != nil {
		t.Fatal("prestage blocked by live traffic", err)
	}
	ws := RequestLedgerSplitWorkspace{Directory: t.TempDir(), Key: [32]byte{0x42}}
	raw := encodeSplitPlan(p, &tr, ws.Key)
	if err = os.WriteFile(filepath.Join(ws.Directory, "plan.pending"), raw[:], 0600); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(ws.Directory, "left.vdb.creating"), []byte("torn"), 0600); err != nil {
		t.Fatal(err)
	}
	var w ledgerWorkspace
	defer w.close()
	plan, err := w.open(t.Context(), &ws, base, RequestLedgerSplit{})
	if err != nil || plan.Parent != p.Parent {
		t.Fatal("resuming interrupted creation", err)
	}
	if _, err = os.Stat(filepath.Join(ws.Directory, "plan")); err != nil {
		t.Fatal(err)
	}
	for i := range raw {
		raw[i] ^= 1
		if _, err = decodeSplitPlan(base, &raw, ws.Key); err == nil {
			t.Fatal("accepted altered plan", i)
		}
		raw[i] ^= 1
	}
}
