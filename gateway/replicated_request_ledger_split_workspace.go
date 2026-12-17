package gateway

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"path/filepath"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/store/durable"
)

// RequestLedgerSplitWorkspace gives one transfer exclusive local storage.
// Keep Key outside Directory and use the same key on restart. The directory
// must be private and its parent must exist. One directory holds one split.
type RequestLedgerSplitWorkspace struct {
	Directory string
	Key       [32]byte
}

type ledgerWorkspace struct {
	lock    *os.File
	root    *os.Root
	files   [3]*os.File
	tables  [3]*durable.Table
	journal replicatedstate.RequestLedgerSplitJournal
}

func (w *ledgerWorkspace) close() error {
	var err error
	for i, t := range w.tables {
		if t != nil {
			err = errors.Join(err, t.Close())
		}
		if w.files[i] != nil {
			err = errors.Join(err, w.files[i].Close())
		}
	}
	if w.root != nil {
		err = errors.Join(err, w.root.Close())
	}
	return errors.Join(err, closeGatewayIssuerLock(w.lock))
}

const splitPlanBytes = 8 + 3*32 + 3*32 + 2*16 + 3*32 + 32

// Bind the voter order and durable stores, but allow endpoint address changes.
func splitRouteDigest(route ReplicatedRoute) [32]byte {
	h := sha256.New()
	authority := replicatedRouteAuthorityDigest(route)
	h.Write(authority[:])
	h.Write(route.RangeIdentity[:])
	h.Write(route.LineageDigest[:])
	h.Write(route.ForwardingRuleDigest[:])
	h.Write(route.Command.RelationManifestDigest[:])
	h.Write(route.LogicalSchemaDigest[:])
	for _, r := range route.Replicas {
		var n [16]byte
		binary.LittleEndian.PutUint64(n[:8], r.Member)
		binary.LittleEndian.PutUint64(n[8:], r.NodeIncarnation)
		h.Write(n[:])
		h.Write(r.Node[:])
		h.Write(r.StoreID[:])
	}
	var digest [32]byte
	h.Sum(digest[:0])
	return digest
}

func splitPlanMAC(raw []byte, key [32]byte) [32]byte {
	h := hmac.New(sha256.New, key[:])
	h.Write([]byte("vibedb/ledger-split-workspace/v1\x00"))
	h.Write(raw)
	var digest [32]byte
	h.Sum(digest[:0])
	return digest
}

func encodeSplitPlan(p RequestLedgerSplit, t *ledgerTransfer, key [32]byte) [splitPlanBytes]byte {
	var frame [splitPlanBytes]byte
	buf := binary.LittleEndian.AppendUint64(frame[:0], p.Epoch)
	for _, id := range [...]*replication.Digest{&p.Parent, &p.Left.Identity, &p.Right.Identity} {
		buf = append(buf, id[:]...)
	}
	for _, bound := range [...]*requestledger.LedgerHome{&p.Left.Start, &p.Left.End, &p.Right.End} {
		buf = append(buf, bound[:]...)
	}
	buf = append(buf, p.Left.Route.Group.GroupID[:]...)
	buf = append(buf, p.Right.Route.Group.GroupID[:]...)
	for _, r := range [...]*ReplicatedRoute{&t.parent.Route, &p.Left.Route, &p.Right.Route} {
		digest := splitRouteDigest(*r)
		buf = append(buf, digest[:]...)
	}
	mac := splitPlanMAC(buf, key)
	copy(frame[len(buf):], mac[:])
	return frame
}

func decodeSplitPlan(base *Snapshot, frame *[splitPlanBytes]byte, key [32]byte) (RequestLedgerSplit, error) {
	var p RequestLedgerSplit
	if base == nil || key == ([32]byte{}) {
		return p, ErrReplicatedCatalog
	}
	mac := splitPlanMAC(frame[:splitPlanBytes-32], key)
	if !hmac.Equal(mac[:], frame[splitPlanBytes-32:]) {
		return p, ErrReplicatedCatalog
	}
	p.Epoch = binary.LittleEndian.Uint64(frame[:])
	buf := frame[8:]
	for _, id := range [...]*replication.Digest{&p.Parent, &p.Left.Identity, &p.Right.Identity} {
		copy(id[:], buf[:32])
		buf = buf[32:]
	}
	for _, bound := range [...]*requestledger.LedgerHome{&p.Left.Start, &p.Left.End, &p.Right.End} {
		copy(bound[:], buf[:32])
		buf = buf[32:]
	}
	p.Right.Start = p.Left.End
	for _, route := range [...]*ReplicatedRoute{&p.Left.Route, &p.Right.Route} {
		group := replication.ID128(buf[:16])
		buf = buf[16:]
		for _, entry := range base.replicatedShards {
			if entry.group.GroupID != group {
				continue
			}
			manifest := base.config.Manifests[entry.manifest]
			info, ok := manifest.ShardMetadataAt(int(entry.shard))
			if !ok {
				return RequestLedgerSplit{}, ErrReplicatedCatalog
			}
			*route, ok = base.ResolveReplicatedRoute(manifest.Distribution(), info.ID, nil)
			if !ok {
				return RequestLedgerSplit{}, ErrReplicatedCatalog
			}
			break
		}
		if route.Group.GroupID != group {
			return RequestLedgerSplit{}, ErrReplicatedCatalogConflict
		}
	}
	if splitRouteDigest(p.Left.Route) != [32]byte(buf[32:64]) || splitRouteDigest(p.Right.Route) != [32]byte(buf[64:96]) {
		return RequestLedgerSplit{}, ErrReplicatedCatalogConflict
	}
	if !p.published(base) {
		t, err := p.prepare(base)
		if err != nil {
			return RequestLedgerSplit{}, err
		}
		if splitRouteDigest(t.parent.Route) != [32]byte(buf[:32]) {
			return RequestLedgerSplit{}, ErrReplicatedCatalogConflict
		}
	}
	return p, nil
}

func (w *ledgerWorkspace) openTable(i int, name string, create bool) error {
	info, err := w.root.Lstat(name)
	opts := durable.Options{OpaqueValues: true}
	if i != 0 {
		opts.MaxDocumentBytes = requestledger.MaxCommandBytes
		opts.Durability = durable.DurabilityBufferedVisible
	}
	if errors.Is(err, os.ErrNotExist) && create {
		tmp := name + ".creating"
		if err = w.root.Remove(tmp); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if err = w.root.Remove(durable.RecoveryJournalPath(tmp)); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		f, err := w.root.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
		if err != nil {
			return err
		}
		t, err := durable.Create(f, opts)
		if err == nil {
			err = t.Close()
		}
		if err = errors.Join(err, f.Sync(), f.Close()); err != nil {
			return err
		}
		// A synchronous table owns a sibling recovery journal. Publish
		// that sibling first. A crash before publishing the root leaves
		// the signed pending plan free to retry creation.
		if err = w.root.Rename(durable.RecoveryJournalPath(tmp), durable.RecoveryJournalPath(name)); err != nil {
			if i == 0 || !errors.Is(err, os.ErrNotExist) {
				return err
			}
		} else if err = fsyncCatalogRoot(w.root); err != nil {
			return err
		}
		if err = w.root.Rename(tmp, name); err != nil {
			return err
		}
		if err = fsyncCatalogRoot(w.root); err != nil {
			return err
		}
	} else if err != nil {
		return err
	} else if !info.Mode().IsRegular() {
		return ErrReplicatedCatalog
	}
	f, err := w.root.OpenFile(name, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	w.files[i] = f
	w.tables[i], err = durable.Open(f, opts)
	return err
}

func loadLedgerSplitPlan(root *os.Root, name string, base *Snapshot, key [32]byte) (RequestLedgerSplit, error) {
	info, err := root.Lstat(name)
	if err != nil {
		return RequestLedgerSplit{}, err
	}
	if !info.Mode().IsRegular() || info.Size() != splitPlanBytes {
		return RequestLedgerSplit{}, ErrReplicatedCatalog
	}
	f, err := root.Open(name)
	if err != nil {
		return RequestLedgerSplit{}, err
	}
	var raw [splitPlanBytes]byte
	_, err = io.ReadFull(f, raw[:])
	if err = errors.Join(err, f.Close()); err != nil {
		return RequestLedgerSplit{}, err
	}
	return decodeSplitPlan(base, &raw, key)
}

func (w *ledgerWorkspace) open(ctx context.Context, ws *RequestLedgerSplitWorkspace, base *Snapshot, plan RequestLedgerSplit) (RequestLedgerSplit, error) {
	var zero RequestLedgerSplit
	if ws.Directory == "" || ws.Key == ([32]byte{}) || !catalogDurabilitySupported() {
		return zero, ErrReplicatedCatalog
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	dir := filepath.Clean(ws.Directory)
	first := plan.Parent != (replication.Digest{})
	if first {
		if err := os.Mkdir(dir, 0700); err != nil && !errors.Is(err, os.ErrExist) {
			return zero, err
		}
		if err := fsyncDir(filepath.Dir(dir)); err != nil {
			return zero, err
		}
	}
	info, err := os.Lstat(dir)
	if err != nil {
		return zero, err
	}
	if !info.IsDir() {
		return zero, ErrReplicatedCatalog
	}
	w.lock, err = openGatewayIssuerLock(filepath.Join(dir, "owner.lock"))
	if err != nil {
		return zero, err
	}
	w.root, err = os.OpenRoot(dir)
	if err != nil {
		return zero, err
	}
	file := "plan"
	saved, err := loadLedgerSplitPlan(w.root, file, base, ws.Key)
	if errors.Is(err, os.ErrNotExist) {
		file = "plan.pending"
		saved, err = loadLedgerSplitPlan(w.root, file, base, ws.Key)
	}
	create := errors.Is(err, os.ErrNotExist) && first
	if !create {
		if err != nil {
			return zero, err
		}
		if first && (plan.Parent != saved.Parent || plan.Epoch != saved.Epoch || ledgerStateRange(plan.Left) != ledgerStateRange(saved.Left) || ledgerStateRange(plan.Right) != ledgerStateRange(saved.Right) || !sameReplicatedCatalogRoute(plan.Left.Route, saved.Left.Route) || !sameReplicatedCatalogRoute(plan.Right.Route, saved.Right.Route)) {
			return zero, ErrReplicatedCatalogConflict
		}
		plan = saved
	}
	if plan.published(base) {
		return plan, nil
	}
	t, err := plan.prepare(base)
	if err != nil {
		return zero, err
	}
	names := [...]string{"journal.vdb", "left.vdb", "right.vdb"}
	if create {
		// A stale stage must never be rebound to a different transfer.
		for _, name := range names {
			if _, err = w.root.Lstat(name); !errors.Is(err, os.ErrNotExist) {
				return zero, ErrReplicatedCatalogConflict
			}
		}
		raw := encodeSplitPlan(plan, &t, ws.Key)
		if err = w.root.Remove("plan.creating"); err != nil && !errors.Is(err, os.ErrNotExist) {
			return zero, err
		}
		f, err := w.root.OpenFile("plan.creating", os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
		if err != nil {
			return zero, err
		}
		_, err = f.Write(raw[:])
		if err = errors.Join(err, f.Sync(), f.Close()); err != nil {
			return zero, err
		}
		if err = w.root.Rename("plan.creating", file); err != nil {
			return zero, err
		}
	}
	if file == "plan.pending" {
		if err = fsyncCatalogRoot(w.root); err != nil {
			return zero, err
		}
	}
	for i, name := range names {
		if err = ctx.Err(); err != nil {
			return zero, err
		}
		if err = w.openTable(i, name, file == "plan.pending"); err != nil {
			return zero, err
		}
	}
	if file == "plan.pending" {
		if err = w.root.Rename(file, "plan"); err != nil {
			return zero, err
		}
	}
	if err = fsyncCatalogRoot(w.root); err != nil {
		return zero, err
	}
	w.journal = replicatedstate.RequestLedgerSplitJournal{Table: w.tables[0], Key: ws.Key, Left: t.bindings[1], Right: t.bindings[2]}
	return plan, nil
}
