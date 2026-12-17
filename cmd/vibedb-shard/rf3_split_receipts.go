package main

import (
	"bufio"
	"context"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"strconv"
	"sync"

	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/splitartifact"
	"github.com/thesyncim/vibedb/internal/splitcontroller"
)

// Child voters retain an independent witness after parent
// retirement. This is local recovery metadata, never child Raft state.
type rf3SplitReceiptCheckpoint struct {
	inventory *rf3AdoptedGroupInventory
	plan      *splitcontroller.Plan
	stream    splitartifact.StreamOptions
	sources   []rafttransport.NodeID
	group     raftmember.GroupKey
	schemas   *rf3SchemaActivator
}

func (c rf3SplitReceiptCheckpoint) CheckpointChildAdoption(ctx context.Context, proof splitcontroller.CertifiedChildAdoption, prepared splitcontroller.PreparedChildRuntime) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	cut, err := c.sourceCut()
	if err != nil {
		return err
	}
	archived := false
	if cut != nil {
		if c.plan.SourceAdmissionIsSealed(cut.State()) {
			archived = true
			err = c.inventory.archiveSplitReceipts(c.group, cut.WriteSplitReceipts)
		}
		if err = errors.Join(err, cut.Close()); err != nil {
			return err
		}
	}
	if !archived {
		if err := c.pullReceipts(ctx); err != nil {
			return err
		}
	}
	return c.inventory.CheckpointChildAdoption(ctx, proof, prepared)
}

// A failed source may have sent a partial prefix. Each attempt starts
// with a new temporary file and requires a complete response before rename.
func (c rf3SplitReceiptCheckpoint) pullReceipts(ctx context.Context) error {
	var failures error
	for _, node := range c.sources {
		if err := ctx.Err(); err != nil {
			return err
		}
		c.stream.SourceNode = node
		err := c.inventory.archiveSplitReceipts(c.group, func(w io.Writer) error {
			return c.inventory.receiptTransfer.Copy(ctx, c.stream, w)
		})
		if err == nil {
			return nil
		}
		failures = errors.Join(failures, err)
	}
	return errors.Join(splitartifact.ErrSource, failures)
}

// A schema swap or removal can invalidate the original admission handle.
// Resolve the live parent again before taking the immutable system cut.
func (c rf3SplitReceiptCheckpoint) sourceCut() (*replicatedstate.SplitReceiptCut, error) {
	if c.schemas == nil {
		return nil, nil
	}
	c.schemas.mu.RLock()
	g := c.schemas.groups[c.group]
	c.schemas.mu.RUnlock()
	if g == nil {
		return nil, nil
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	c.schemas.mu.RLock()
	live := c.schemas.groups[c.group] == g
	c.schemas.mu.RUnlock()
	if !live || g.quiesced || g.identity.Group != c.group || g.apply == nil {
		return nil, nil
	}
	return g.apply.SplitReceiptCut()
}

func splitReceiptName(group raftmember.GroupKey) string {
	var name [128]byte
	b := append(name[:0], "split-receipts-"...)
	b = hex.AppendEncode(b, group.GroupID[:])
	b = hex.AppendEncode(append(b, '-'), group.ShardIncarnation[:])
	return string(strconv.AppendUint(append(b, '-'), group.TopologyRecoveryEpoch, 10))
}

var receiptArchiveWriters = sync.Pool{New: func() any { return bufio.NewWriterSize(io.Discard, 16<<10) }}

// Keep a single generation per parent. A later sealed cut supersedes the
// previous one because direct lanes retain only their last sequence.
func (inv *rf3AdoptedGroupInventory) archiveSplitReceipts(group raftmember.GroupKey, write func(io.Writer) error) error {
	inv.receiptMu.Lock()
	defer inv.receiptMu.Unlock()
	inv.mu.Lock()
	root := inv.root
	inv.mu.Unlock()
	if root == nil {
		return errRF3Serving
	}
	name := splitReceiptName(group)
	tmp := name + ".tmp"
	if err := root.Remove(tmp); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	f, err := root.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer root.Remove(tmp)
	out := receiptArchiveWriters.Get().(*bufio.Writer)
	out.Reset(f)
	defer func() { out.Reset(io.Discard); receiptArchiveWriters.Put(out) }()
	err = write(out)
	if err == nil {
		err = out.Flush()
	}
	if err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	r := inv.reader(group)
	r.mu.Lock()
	defer r.mu.Unlock()
	if err = root.Rename(tmp, name); err != nil {
		return err
	}
	r.reset()
	dir, err := root.Open(".")
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}

// A small direct-mapped cache bounds open descriptors. Archive files are
// immutable until replacement by archiveSplitReceipts, which takes the same
// slot lock before publishing and invalidates the old handle.
type receiptReader struct {
	mu    sync.Mutex
	group raftmember.GroupKey
	f     *os.File
	size  int64
}

func (inv *rf3AdoptedGroupInventory) reader(g raftmember.GroupKey) *receiptReader {
	return &inv.readers[int(g.GroupID[0]^g.GroupID[15])%len(inv.readers)]
}

func (r *receiptReader) reset() {
	if r.f != nil {
		_ = r.f.Close()
		r.f = nil
	}
}

func (inv *rf3AdoptedGroupInventory) splitCommitReceipt(group raftmember.GroupKey, cmd replication.CommandView, manifest [32]byte) (int64, bool) {
	q, ok := replicatedstate.NewSplitReceiptChallenge(cmd, manifest)
	if !ok {
		return 0, false
	}
	buf := receiptBuffers.Get().(*receiptLookupBuffers)
	defer receiptBuffers.Put(buf)
	return inv.lookupReceipt(group, q, &buf.proof)
}

func (inv *rf3AdoptedGroupInventory) lookupReceipt(group raftmember.GroupKey, q replicatedstate.SplitReceiptChallenge, dst *replicatedstate.SplitReceiptProof) (int64, bool) {
	if inv == nil {
		return 0, false
	}
	r := inv.reader(group)
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.f == nil || r.group != group {
		r.reset()
		r.f, r.size = inv.openSplitReceipts(group)
		if r.f == nil {
			return 0, false
		}
		r.group = group
	}
	return q.Lookup(r.f, r.size, dst)
}

func (inv *rf3AdoptedGroupInventory) openSplitReceipts(group raftmember.GroupKey) (*os.File, int64) {
	if inv == nil {
		return nil, 0
	}
	inv.mu.Lock()
	root := inv.root
	inv.mu.Unlock()
	if root == nil {
		return nil, 0
	}
	f, err := root.Open(splitReceiptName(group))
	if err != nil {
		return nil, 0
	}
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() {
		f.Close()
		return nil, 0
	}
	return f, info.Size()
}
