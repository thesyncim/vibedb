package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"strconv"
	"sync"

	"github.com/thesyncim/vibedb/gateway"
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
	ancestors []gateway.SplitReceiptArchive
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
	if err := c.inheritReceipts(ctx); err != nil {
		return err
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

// The lookup reader binary-searches fixed-width, strictly ordered lanes.
// Check that structure before rename, even when a chunk splits a record.
// The operation-specific seal is verified later against the caller's challenge.
type receiptArchiveWriter struct {
	out      *bufio.Writer
	previous [16]byte
	partial  replicatedstate.SplitReceiptProof
	used     int
}

func (w *receiptArchiveWriter) accept(record []byte) bool {
	if bytes.Compare(record[:16], w.previous[:]) <= 0 ||
		int64(binary.LittleEndian.Uint64(record[16:24])) < 0 ||
		[32]byte(record[24:]) == ([32]byte{}) {
		return false
	}
	copy(w.previous[:], record[:16])
	return true
}

func (w *receiptArchiveWriter) Write(data []byte) (int, error) {
	p := data
	if w.used != 0 {
		n := copy(w.partial[w.used:], p)
		w.used += n
		p = p[n:]
		if w.used == len(w.partial) {
			if !w.accept(w.partial[:]) {
				return 0, splitartifact.ErrChunk
			}
			w.used = 0
		}
	}
	for len(p) >= len(w.partial) {
		if !w.accept(p[:len(w.partial)]) {
			return 0, splitartifact.ErrChunk
		}
		p = p[len(w.partial):]
	}
	if len(p) > 0 {
		w.used = copy(w.partial[:], p)
	}
	return w.out.Write(data)
}

var receiptArchiveWriters = sync.Pool{New: func() any { return &receiptArchiveWriter{out: bufio.NewWriterSize(io.Discard, 16<<10)} }}

// Keep a single generation per parent. A later sealed cut supersedes the
// previous one because direct lanes retain only their last sequence.
func (inv *rf3AdoptedGroupInventory) archiveSplitReceipts(group raftmember.GroupKey, write func(io.Writer) error) error {
	return inv.archiveReceiptFile(splitReceiptName(group), inv.reader(group), write)
}

func (inv *rf3AdoptedGroupInventory) archiveReceiptFile(name string, r *receiptReader, write func(io.Writer) error) error {
	inv.receiptMu.Lock()
	defer inv.receiptMu.Unlock()
	inv.mu.Lock()
	root := inv.root
	inv.mu.Unlock()
	if root == nil {
		return errRF3Serving
	}
	tmp := name + ".tmp"
	if err := root.Remove(tmp); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	f, err := root.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer root.Remove(tmp)
	out := receiptArchiveWriters.Get().(*receiptArchiveWriter)
	out.out.Reset(f)
	defer func() {
		out.out.Reset(io.Discard)
		*out = receiptArchiveWriter{out: out.out}
		receiptArchiveWriters.Put(out)
	}()
	err = write(out)
	if err == nil {
		if out.used != 0 {
			err = io.ErrUnexpectedEOF
		} else {
			err = out.out.Flush()
		}
	}
	if err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	if r != nil {
		r.mu.Lock()
		defer r.mu.Unlock()
	}
	if err = root.Rename(tmp, name); err != nil {
		return err
	}
	if r != nil {
		r.reset()
	}
	return syncReceiptRoot(root)
}
func syncReceiptRoot(root *os.Root) error {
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
	inherited [32]byte
	mu        sync.Mutex
	group     raftmember.GroupKey
	f         *os.File
	size      int64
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
	if r.f == nil || r.group != group || (r.inherited != ([32]byte{}) && r.inherited != q.Manifest) {
		r.reset()
		r.inherited = [32]byte{}
		r.f, r.size = inv.openSplitReceipts(group)
		if r.f == nil && q.Manifest != ([32]byte{}) {
			r.f, r.size = inv.openReceiptFile(inheritedReceiptName(gateway.SplitReceiptArchiveDigest(group, q.Manifest)))
			r.inherited = q.Manifest
		}
		if r.f == nil {
			return 0, false
		}
		r.group = group
	}
	return q.Lookup(r.f, r.size, dst)
}

func (inv *rf3AdoptedGroupInventory) openSplitReceipts(group raftmember.GroupKey) (*os.File, int64) {
	return inv.openReceiptFile(splitReceiptName(group))
}

func (inv *rf3AdoptedGroupInventory) openReceiptFile(name string) (*os.File, int64) {
	if inv == nil {
		return nil, 0
	}
	inv.mu.Lock()
	root := inv.root
	inv.mu.Unlock()
	if root == nil {
		return nil, 0
	}
	f, err := root.Open(name)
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

func inheritedReceiptName(digest [32]byte) string {
	return "split-history-" + hex.EncodeToString(digest[:])
}

// Keep the operation, partition plan and child in the normal authenticated
// request. Bind the archive selector to the original admission digest.
func ancestorIdentity(base splitartifact.Identity, key [32]byte) splitartifact.Identity {
	var buf [65]byte
	buf[0] = 1
	copy(buf[1:33], base.ArtifactDigest[:])
	copy(buf[33:], key[:])
	base.ArtifactDigest = sha256.Sum256(buf[:])
	return base
}

var historyCopyBuffers = sync.Pool{New: func() any { return new([splitartifact.ReceiptChunkBytes]byte) }}

func (inv *rf3AdoptedGroupInventory) receiptHistory(archives []gateway.SplitReceiptArchive) splitcontroller.ReceiptHistory {
	if len(archives) == 0 {
		return nil
	}
	return func(ctx context.Context, base, id splitartifact.Identity, w io.Writer) error {
		for _, a := range archives {
			if ancestorIdentity(base, a.Digest) != id {
				continue
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			var f *os.File
			var size int64
			if a.Parent != (raftmember.GroupKey{}) {
				f, size = inv.openSplitReceipts(a.Parent)
			}
			if f == nil {
				f, size = inv.openReceiptFile(inheritedReceiptName(a.Digest))
			}
			if f == nil {
				return splitartifact.ErrSource
			}
			defer f.Close()
			buf := historyCopyBuffers.Get().(*[splitartifact.ReceiptChunkBytes]byte)
			defer historyCopyBuffers.Put(buf)
			for size > 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
				p := buf[:min(size, int64(len(buf)))]
				if _, err := io.ReadFull(f, p); err != nil {
					return err
				}
				n, err := w.Write(p)
				if err != nil {
					return err
				}
				if n != len(p) {
					return io.ErrShortWrite
				}
				size -= int64(n)
			}
			return nil
		}
		return splitartifact.ErrUnauthorized
	}
}

// A local parent file can be linked without duplicating its data. Each
// completed ancestor survives a restart independently of the adoption.
func (c rf3SplitReceiptCheckpoint) inheritReceipts(ctx context.Context) error {
	if len(c.ancestors) == 0 {
		return nil
	}
	inv := c.inventory
	inv.mu.Lock()
	root := inv.root
	inv.mu.Unlock()
	if root == nil {
		return errRF3Serving
	}
	base := c.stream.Identity
	for _, a := range c.ancestors {
		if err := ctx.Err(); err != nil {
			return err
		}
		name := inheritedReceiptName(a.Digest)
		if st, err := root.Lstat(name); err == nil {
			if !st.Mode().IsRegular() || st.Size()%int64(len(replicatedstate.SplitReceiptProof{})) != 0 {
				return splitartifact.ErrChunk
			}
			continue
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if a.Parent != (raftmember.GroupKey{}) {
			parent := splitReceiptName(a.Parent)
			if info, err := root.Lstat(parent); err == nil && (!info.Mode().IsRegular() || info.Size()%int64(len(replicatedstate.SplitReceiptProof{})) != 0) {
				return splitartifact.ErrChunk
			}
			err := root.Link(parent, name)
			if err == nil || errors.Is(err, os.ErrExist) {
				continue
			}
			if !errors.Is(err, os.ErrNotExist) {
				return err
			}
		}
		c.stream.Identity = ancestorIdentity(base, a.Digest)
		var failure error
		for _, node := range c.sources {
			if err := ctx.Err(); err != nil {
				return err
			}
			c.stream.SourceNode = node
			failure = inv.archiveReceiptFile(name, nil, func(w io.Writer) error {
				return inv.receiptTransfer.Copy(ctx, c.stream, w)
			})
			if failure == nil {
				break
			}
		}
		if len(c.sources) == 0 || failure != nil {
			return errors.Join(splitartifact.ErrSource, failure)
		}
	}
	// Covers local links and a retry after an ambiguous directory barrier.
	return syncReceiptRoot(root)
}
