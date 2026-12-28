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
	"sync/atomic"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/memlife"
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
	stage    receiptStage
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

const receiptArchiveBufferBytes = 16 << 10

var receiptArchiveWriters = memlife.NewPool(func() *receiptArchiveWriter {
	return &receiptArchiveWriter{out: bufio.NewWriterSize(io.Discard, receiptArchiveBufferBytes)}
}, (*receiptArchiveWriter).reset)

func (w *receiptArchiveWriter) reset() bool {
	// stage.close has detached the root and both files, even on failure.
	w.out.Reset(io.Discard)
	w.previous = [16]byte{}
	w.partial = replicatedstate.SplitReceiptProof{}
	w.used = 0
	return w.out.Size() <= receiptArchiveBufferBytes
}

// Keep a single generation per parent. A later sealed cut supersedes the
// previous one because direct lanes retain only their last sequence.
func (inv *rf3AdoptedGroupInventory) archiveSplitReceipts(group raftmember.GroupKey, write func(io.Writer) error) error {
	return inv.archiveReceiptFile(splitReceiptName(group), inv.reader(group), write)
}

func (inv *rf3AdoptedGroupInventory) archiveReceiptFile(name string, r *receiptReader, write func(io.Writer) error) (err error) {
	inv.receiptMu.Lock()
	defer inv.receiptMu.Unlock()
	inv.mu.Lock()
	root := inv.root
	inv.mu.Unlock()
	if root == nil {
		return errRF3Serving
	}
	out := receiptArchiveWriters.Get()
	defer func() {
		if cleanup := out.stage.close(); cleanup != nil {
			err = errors.Join(err, cleanup)
		}
		receiptArchiveWriters.Put(out)
	}()
	if err := out.stage.open(root, name); err != nil {
		return err
	}
	out.out.Reset(&out.stage)
	if err = write(out); err != nil {
		return err
	}
	if out.used != 0 {
		return io.ErrUnexpectedEOF
	}
	if err = out.out.Flush(); err != nil {
		return err
	}
	changed, err := out.stage.finish()
	if err != nil || !changed {
		return err
	}
	if r != nil {
		r.mu.Lock()
		defer r.mu.Unlock()
	}
	if err = root.Rename(receiptStageName, name); err != nil {
		return err
	}
	out.stage.temporary = false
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

// A cache slot owns one reference to each open file. An export pins
// the exact inode before dropping the slot lock. Replacement, eviction
// and shutdown can proceed while a slow remote receiver drains the cut.
type receiptFile struct {
	*os.File
	size int64
	refs atomic.Int64

	// Protected by the reader slot lock. Exports only access File and size.
	last  replicatedstate.SplitReceiptProof
	index *receiptSearch
}

func cacheReceiptFile(f *os.File, size int64) *receiptFile {
	if f == nil {
		return nil
	}
	h := &receiptFile{File: f, size: size}
	h.refs.Store(1)
	return h
}

func (h *receiptFile) release() {
	if h != nil && h.refs.Add(-1) == 0 {
		_ = h.Close()
	}
}

// Keep at most one direct and one inherited handle per slot. A direct
// archive may be from a later split of a retained parent and no longer
// contain the requested lane sequence.
type receiptReader struct {
	mu               sync.Mutex
	group            raftmember.GroupKey
	f, history       *receiptFile
	digest, manifest [32]byte
}

func (inv *rf3AdoptedGroupInventory) reader(g raftmember.GroupKey) *receiptReader {
	return &inv.readers[int(g.GroupID[0]^g.GroupID[15])%len(inv.readers)]
}

func (r *receiptReader) reset() {
	r.f.release()
	r.history.release()
	r.f, r.history = nil, nil
	r.digest, r.manifest = [32]byte{}, [32]byte{}
}

func (r *receiptReader) selectGroup(inv *rf3AdoptedGroupInventory, g raftmember.GroupKey) {
	if r.group != g {
		r.reset()
		r.group = g
	}
	if r.f == nil && r.history == nil && g != (raftmember.GroupKey{}) {
		r.f = cacheReceiptFile(inv.openSplitReceipts(g))
	}
}

func (r *receiptReader) inheritedFile(inv *rf3AdoptedGroupInventory, digest [32]byte) *receiptFile {
	if r.history == nil || r.digest != digest {
		r.history.release()
		r.history = cacheReceiptFile(inv.openReceiptFile(inheritedReceiptName(digest)))
		r.digest = digest
		r.manifest = [32]byte{}
	}
	return r.history
}

func (inv *rf3AdoptedGroupInventory) pinArchive(a gateway.SplitReceiptArchive) *receiptFile {
	r := inv.reader(a.Parent)
	if a.Parent == (raftmember.GroupKey{}) {
		r = &inv.readers[int(a.Digest[0])%len(inv.readers)]
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.selectGroup(inv, a.Parent)
	h := r.f
	if h == nil || h.size%int64(len(replicatedstate.SplitReceiptProof{})) != 0 {
		h = r.inheritedFile(inv, a.Digest)
	}
	if h != nil {
		h.refs.Add(1)
	}
	return h
}

func (inv *rf3AdoptedGroupInventory) splitCommitReceipt(group raftmember.GroupKey, cmd replication.CommandView, manifest [32]byte) (int64, bool) {
	q, ok := replicatedstate.NewSplitReceiptChallenge(cmd, manifest)
	if !ok {
		return 0, false
	}
	buf := receiptBuffers.Get()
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
	r.selectGroup(inv, group)
	if r.f != nil {
		if n, ok := r.f.lookup(q, dst); ok {
			return n, true
		}
	}
	if q.Manifest == ([32]byte{}) {
		return 0, false
	}
	if r.history == nil || r.manifest != q.Manifest {
		if r.inheritedFile(inv, gateway.SplitReceiptArchiveDigest(group, q.Manifest)) == nil {
			return 0, false
		}
		r.manifest = q.Manifest
	}
	return r.history.lookup(q, dst)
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

var historyCopyBuffers memlife.Pool[[splitartifact.ReceiptChunkBytes]byte]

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
			return inv.exportArchive(ctx, a, w)
		}
		return splitartifact.ErrUnauthorized
	}
}

func (inv *rf3AdoptedGroupInventory) exportArchive(ctx context.Context, a gateway.SplitReceiptArchive, w io.Writer) error {
	f := inv.pinArchive(a)
	if f == nil {
		return splitartifact.ErrSource
	}
	defer f.release()
	buf := historyCopyBuffers.Get()
	defer historyCopyBuffers.Put(buf)
	for offset := int64(0); offset < f.size; {
		if err := ctx.Err(); err != nil {
			return err
		}
		size := min(f.size-offset, int64(len(buf)))
		p := buf[:size:size]
		if _, err := f.ReadAt(p, offset); err != nil {
			return err
		}
		n, err := w.Write(p)
		if err != nil {
			return err
		}
		if n != len(p) {
			return io.ErrShortWrite
		}
		offset += int64(n)
	}
	return nil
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
