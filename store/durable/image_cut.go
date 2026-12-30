package durable

import (
	"context"
	"errors"
	"os"
	"path/filepath"

	"github.com/thesyncim/vibedb/pkg/dbimage"
	"github.com/thesyncim/vibedb/pkg/storeio"
)

// WithImageCut holds the transaction decision log, table writers and
// publication gates in commit order while stage copies a private image.
// The caller owns the catalog and supplies every materialized table once.
// stage must never call back into the tables.
func (l *TxnLog) WithImageCut(ctx context.Context, tables []*Table, stage func(marker string) error) error {
	if l == nil || stage == nil {
		return ErrTxnTable
	}
	l.commitMu.Lock()
	defer l.commitMu.Unlock()
	if l.poison != nil {
		return errors.Join(ErrTxnLogPoisoned, l.poison)
	}
	if l.root == nil || l.checkpointGroup != nil || l.checkpointGroupRetired {
		return ErrTxnTable
	}
	for _, t := range tables {
		if t == nil {
			return ErrTxnTable
		}
	}
	sortTableSnapshotOrder(tables)
	for i, t := range tables {
		if i > 0 && t == tables[i-1] {
			return ErrTxnTable
		}
	}
	hold, err := seizeSnapshotCutContext(ctx, tables)
	if err != nil {
		return err
	}
	defer hold.release()
	return stage(filepath.Join(l.dir, txnMarkerFilename))
}

// ImagePosition requires the enclosing WithImageCut.
func (t *Table) ImagePosition() storeio.RecoveryPosition { return t.journal.Position() }

// ImageHeader reads a tentative header for restart without holding the
// table lock across WAL I/O. The final cut rechecks it under all gates.
func (t *Table) ImageHeader() (storeio.RecoveryJournalHeader, bool) {
	t.writer.Lock()
	defer t.writer.Unlock()
	return t.ImagePosition().Header, t.journal.IsReplayFold()
}

// ReadImageCommit observes redo under the same lock order as a database
// snapshot. Only the journal is needed, so leave all deferred index and
// primary work to its usual owner. Avoid taking unrelated table locks.
func (l *TxnLog) ReadImageCommit(t *Table, name string, pos storeio.RecoveryPosition, reader *storeio.ImageDelta) (storeio.RecoveryPosition, []byte, error) {
	l.commitMu.Lock()
	defer l.commitMu.Unlock()
	if l.poison != nil {
		return pos, nil, errors.Join(ErrTxnLogPoisoned, l.poison)
	}
	if l.root == nil || l.checkpointGroup != nil || l.checkpointGroupRetired {
		return pos, nil, ErrTxnTable
	}
	t.writer.Lock()
	defer t.writer.Unlock()
	t.snapshotGate.RLock()
	defer t.snapshotGate.RUnlock()
	if t.closed {
		return pos, nil, ErrClosed
	}
	if t.journal == nil || t.journal.LiveEndGeneration() != max(t.Generation(), t.heldGeneration) {
		return pos, nil, storeio.ErrJournalGap
	}
	// The next commit is one that readers see, unless pos has reached the last
	// of those. A held one must not leave this process before its sync.
	if pos.Generation >= t.Generation() {
		if err := t.settleHeldLocked(); err != nil {
			return pos, nil, err
		}
	}
	next, raw, err := t.journal.ReadCommit(name, pos, reader)
	if split := t.imageSplit.Load(); split != nil && err == nil {
		split.ObserveCommit(pos, next, raw)
	}
	return next, raw, err
}

// ImageMarkerPosition requires the enclosing WithImageCut.
func (l *TxnLog) ImageMarkerPosition() storeio.MarkerPosition { return l.marker.ImagePosition() }

// WithJournalCut observes all writers in snapshot order. Journal bytes
// require no parent materialization. The visitor must not call SQL.
func (l *TxnLog) WithJournalCut(ctx context.Context, order []*Table, visit func(*storeio.TxnMarker) error) error {
	l.commitMu.Lock()
	defer l.commitMu.Unlock()
	if l.poison != nil {
		return errors.Join(ErrTxnLogPoisoned, l.poison)
	}
	if l.root == nil || l.checkpointGroup != nil || l.checkpointGroupRetired {
		return ErrTxnTable
	}
	if visit == nil {
		return ErrTxnTable
	}
	for _, t := range order {
		if t == nil {
			return ErrTxnTable
		}
	}
	sortTableSnapshotOrder(order)
	hold := snapshotCutHold{order: order}
	defer func() { hold.release() }()
	for i, t := range order {
		if err := ctx.Err(); err != nil {
			return err
		}
		if i > 0 && order[i-1] == t {
			return ErrTxnTable
		}
		t.writer.Lock()
		hold.writers++
		if t.closed {
			return ErrClosed
		}
		// The journals and the generations the visitor reads must agree.
		if err := t.settleHeldLocked(); err != nil {
			return err
		}
	}
	return visit(l.marker)
}

// AppendImage requires the enclosing WithJournalCut.
func (t *Table) AppendImage(dst *storeio.ImageDelta, name string, p storeio.RecoveryPosition) error {
	return t.journal.AppendImage(dst, name, p)
}

// RetireImageWriter requires WithJournalCut and terminal ownership of the
// catalog. Reject queued mutations but retain existing read leases. Close
// performs the normal teardown when the last connection releases the owner.
func (t *Table) RetireImageWriter() { t.closed = true }

// TrackImageSplits enables bounded retention for the newest image
// cursor. Older cursors can still fall back to a fresh image at a gap.
func (t *Table) TrackImageSplits() *storeio.ImageSplit {
	return t.ResumeImageSplits([32]byte{}, [32]byte{})
}

// ResumeImageSplits runs under the table writer gate. A different
// checkpoint or an active owner starts with empty retention.
func (t *Table) ResumeImageSplits(key, seed [32]byte) *storeio.ImageSplit {
	if old := t.imageSplit.Load(); old != nil && old.Claim(key, seed) {
		return old
	}
	s := new(storeio.ImageSplit)
	if old := t.imageSplit.Swap(s); old != nil {
		old.Close()
	}
	return s
}

func (t *Table) StopImageSplits(s *storeio.ImageSplit) {
	t.imageSplit.CompareAndSwap(s, nil)
	s.Close()
}

// AppendSplitImage requires WithJournalCut.
func (t *Table) AppendSplitImage(d *storeio.ImageDelta, name string, p, replica storeio.RecoveryPosition, s *storeio.ImageSplit, marker storeio.TxnMarkerHeader) (storeio.RecoveryPosition, error) {
	return t.StreamSplitImage(d, name, p, replica, s, marker, nil)
}

// StreamSplitImage requires WithJournalCut. Only a complete group may be published.
func (t *Table) StreamSplitImage(d *storeio.ImageDelta, name string, p, replica storeio.RecoveryPosition, s *storeio.ImageSplit, marker storeio.TxnMarkerHeader, out *storeio.SplitOutput) (storeio.RecoveryPosition, error) {
	if s == nil || t.imageSplit.Load() != s {
		return replica, storeio.ErrJournalGap
	}
	return s.AppendTo(d, t.journal, name, p, replica, marker, out)
}

// RecoverImageRotation requires WithJournalCut.
func (t *Table) RecoverImageRotation(s *storeio.ImageSplit, from storeio.RecoveryPosition, rotation *storeio.ImageRotation, buf []byte) bool {
	return s != nil && t.imageSplit.Load() == s && s.RecoverRotation(t.journal, from, rotation, buf)
}

// RecoverImageFold requires WithJournalCut. Only the current owner can
// retain bytes from the journal window folded during source recovery.
func (t *Table) RecoverImageFold(s *storeio.ImageSplit, from storeio.RecoveryPosition, proof [32]byte, buf []byte) bool {
	return s != nil && t.imageSplit.Load() == s && s.RecoverFold(t.journal, from, proof, buf)
}

// ImagePrefix requires WithJournalCut.
func (t *Table) ImagePrefix(p storeio.RecoveryPosition) ([32]byte, [32]byte, bool) {
	return t.journal.ImagePrefix(p)
}

// HasRecoveredImage is for catalog initialization before writers start.
func (t *Table) HasRecoveredImage() bool { return t.journal.HasRecoveredImage() }

// CanRecoverFold also checks for an earlier recovery proof at open.
func (t *Table) CanRecoverFold() bool { return t.journal.CanRecoverFold() }

// PreserveImageFold runs during catalog open, before admitting writers.
func (t *Table) PreserveImageFold(key [32]byte, base, seq, offset uint64) bool {
	s := new(storeio.ImageSplit)
	retained, restored := t.loadSplitArchive(s, key, base, seq, offset)
	if retained && s.Park(key) && t.imageSplit.CompareAndSwap(nil, s) {
		if !restored {
			t.saveSplitArchive(s)
		}
		return true
	}
	s.Close()
	return false
}

// LiveReplayWindow reports replayed redo still available to a publisher at open.
func (t *Table) LiveReplayWindow() bool { return t.journal.LiveReplayWindow() }

// PinSplitImage requires WithJournalCut. Release a successful pin before
// acquiring any writer gates again.
func (t *Table) PinSplitImage(s *storeio.ImageSplit, from storeio.RecoveryPosition, pin *storeio.SplitPin) bool {
	return s != nil && t.imageSplit.Load() == s && s.Pin(t.journal, from, pin)
}

// FreezeImage requires the enclosing WithJournalCut.
func (t *Table) FreezeImage(name string, p storeio.RecoveryPosition, write func([]byte) error, view *storeio.ImageRange) error {
	return t.journal.FreezeAppend(name, p, write, view)
}

// InstallImage copies a closed checkpoint and creates its fresh journal in
// a private staging directory. Never synthesize a journal for existing data.
func InstallImage(path string, image dbimage.File, buf []byte, options Options) error {
	if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
		return errors.Join(os.ErrExist, err)
	}
	if err := image.Install(path, buf); err != nil {
		return err
	}
	o, err := NormalizeOptions(options)
	if err != nil {
		return err
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	geom, err := storeio.DiscoverMutableInlineBootstrap(f)
	if err != nil {
		return err
	}
	root, _, _, err := storeio.RecoverInlineStateRoot(f, geom.PageSize, make([]byte, geom.MaxPageSize))
	if err != nil {
		return err
	}
	if _, err = os.Lstat(RecoveryJournalPath(path)); !errors.Is(err, os.ErrNotExist) {
		return errors.Join(os.ErrExist, err)
	}
	header := recoveryJournalHeaderFor(root.StoreID, root.State.JournalID, root.PageSize,
		o.MaxKeyBytes, o.InlineValueBytes,
		recoveryJournalInitialDocumentBytes(o.Durability, o.InlineValueBytes, o.MaxDocumentBytes),
		root.Generation, 0, o.SealedRecoveryJournalBytes, o.PortableSealedCapacity)
	return createSiblingRecoveryJournal(path, header)
}
