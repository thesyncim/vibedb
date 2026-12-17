package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"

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
			stream, err := splitartifact.OpenStream(ctx, c.stream)
			if err != nil {
				return err
			}
			defer stream.Close()
			_, err = io.Copy(w, stream)
			return err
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
	return fmt.Sprintf("split-receipts-%x-%x-%d", group.GroupID, group.ShardIncarnation, group.TopologyRecoveryEpoch)
}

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
	out := bufio.NewWriterSize(f, 16<<10)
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
	if err = root.Rename(tmp, name); err != nil {
		return err
	}
	dir, err := root.Open(".")
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}

func (inv *rf3AdoptedGroupInventory) splitCommitReceipt(group raftmember.GroupKey, cmd replication.CommandView, manifest [32]byte) (int64, bool) {
	if inv == nil {
		return 0, false
	}
	inv.mu.Lock()
	root := inv.root
	inv.mu.Unlock()
	if root == nil {
		return 0, false
	}
	f, err := root.Open(splitReceiptName(group))
	if err != nil {
		return 0, false
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() {
		return 0, false
	}
	return replicatedstate.SplitCommitReceipt(f, info.Size(), cmd, manifest)
}
