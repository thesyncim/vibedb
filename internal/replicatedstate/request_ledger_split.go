package replicatedstate

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"

	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/store/durable"
)

// RequestLedgerSplitImage describes the moving half of a private physical
// copy at one applied index. It does not grant serving authority. A later
// fence must still cover writes after this cut and any execution pins.
type RequestLedgerSplitImage struct {
	Fence                                                 SnapshotFence
	Parent, Child                                         RequestLedgerRange
	Rows, ResidentBytes, ReservedBytes, AckRows, AckBytes uint64
	OpenRequests                                          uint64
	Digest                                                [32]byte
}

func (r RequestLedgerSplitImage) validSplit() bool {
	return r.Parent.contains(r.Child.Start) && r.Child.Start != r.Parent.Start &&
		r.Child.valid() && r.Child.End == r.Parent.End && r.Child.Identity != r.Parent.Identity
}

func (r RequestLedgerSplitImage) validHalf() bool {
	return r.validSplit() || (r.Child.valid() && r.Parent.contains(r.Child.End) &&
		r.Child.Start == r.Parent.Start && r.Child.End != r.Parent.End &&
		r.Child.End != (requestledger.LedgerHome{}) && r.Child.Identity != r.Parent.Identity)
}

// RequestLedgerSplitScratch belongs to one transfer worker. Its zero value
// is ready to use. It retains bounded read buffers, never a generation lease.
type RequestLedgerSplitScratch struct {
	journal                   splitJournalScratch
	children                  [6]ledgerChildWitness
	snapshot, stage           durable.Snapshot
	compared                  []byte
	lower, upper              [33]byte
	overflow, plan, highwater []byte
}

// StreamRequestLedgerSplit pins just the hidden table. The owner lock is
// released before the first read or sink call, allowing concurrent apply.
// Sink receives borrowed bytes in primary-key order. Stage them privately
// and discard the stage on any error. The caller supplies a ReadIndex floor.
func (m *Machine) StreamRequestLedgerSplit(ctx context.Context, parent, child RequestLedgerRange, minimumApplied uint64, scratch *RequestLedgerSplitScratch, sink func(key, value []byte) error) (RequestLedgerSplitImage, error) {
	var zero RequestLedgerSplitImage
	image := RequestLedgerSplitImage{Parent: parent, Child: child}
	if m == nil || ctx == nil || minimumApplied == 0 || scratch == nil || sink == nil || !image.validSplit() {
		return zero, ErrRequestLedgerRead
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	snap := &scratch.snapshot
	if err := m.pinLedgerSplit(&image, minimumApplied, snap); err != nil {
		return zero, err
	}
	err := image.stream(ctx, snap, scratch, sink)
	if err = errors.Join(err, snap.Close()); err != nil {
		return zero, err
	}
	return image, nil
}

func (m *Machine) pinLedgerSplit(image *RequestLedgerSplitImage, floor uint64, snap *durable.Snapshot, stages ...*durable.Table) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.checkUsable(); err != nil {
		return err
	}
	if !m.initialized || m.options.RequestLedgerRange != image.Parent {
		return ErrWrongBinding
	}
	for _, stage := range stages {
		for _, member := range m.members {
			if member.Table == stage {
				return ErrWrongBinding
			}
		}
	}
	if m.publication.Applied < floor {
		return ErrReadBehind
	}
	image.Fence = m.transactionRecoveryFenceLocked()
	return m.system.Table.SnapshotInto(snap)
}

// Verify compares a private, ledger-only table with the authenticated
// sender's image, including tombstones, issuer state and auxiliary indexes.
// Extra keys, even outside the requested interval, invalidate the copy.
func (r RequestLedgerSplitImage) Verify(ctx context.Context, stage *durable.Snapshot, scratch *RequestLedgerSplitScratch) error {
	if ctx == nil || stage == nil || scratch == nil || !r.validHalf() || r.Fence.Applied == 0 || stage.Len() != r.Rows {
		return ErrInconsistentSnapshot
	}
	copy := RequestLedgerSplitImage{Parent: r.Parent, Child: r.Child, Fence: r.Fence}
	if err := copy.stream(ctx, stage, scratch, nil); err != nil {
		return err
	}
	if r.OpenRequests != copy.OpenRequests || r.Rows != copy.Rows || r.ResidentBytes != copy.ResidentBytes || r.ReservedBytes != copy.ReservedBytes || r.AckRows != copy.AckRows || r.AckBytes != copy.AckBytes || r.Digest != copy.Digest {
		return ErrInconsistentSnapshot
	}
	return nil
}

func (r *RequestLedgerSplitImage) stream(ctx context.Context, snap *durable.Snapshot, scratch *RequestLedgerSplitScratch, sink func([]byte, []byte) error) error {
	scan := requestLedgerImageScanner{snapshot: snap, authority: r.Child, inlinePlan: scratch.plan[:0], highwaterRaw: scratch.highwater[:0]}
	defer func() { scratch.plan = scan.inlinePlan[:0]; scratch.highwater = scan.highwaterRaw[:0] }()
	h := sha256.New()
	if r.Child.Start == r.Parent.Start {
		h.Write([]byte("vibedb/request-ledger/split-left/v1\x00"))
	} else {
		h.Write([]byte("vibedb/request-ledger/split/v1\x00"))
	}
	binding := SplitCaptureBindingDigest(r.Fence.Binding)
	h.Write(binding[:])
	h.Write(r.Fence.RelationManifestDigest[:])
	h.Write(r.Fence.SnapshotBaseDigest[:])
	h.Write(r.Fence.DataChainDigest[:])
	h.Write(r.Fence.LastEntryDigest[:])
	var frame [16]byte
	binary.LittleEndian.PutUint64(frame[:8], r.Fence.Applied)
	binary.LittleEndian.PutUint64(frame[8:], r.Fence.LastTerm)
	h.Write(frame[:])
	binary.LittleEndian.PutUint64(frame[:8], r.Fence.ReplicaSetVersion)
	h.Write(frame[:8])
	h.Write(r.Parent.Identity[:])
	h.Write(r.Parent.Start[:])
	if r.Child.Start == r.Parent.Start {
		// The right child already binds the upper parent bound via Child.End.
		h.Write(r.Parent.End[:])
	}
	h.Write(r.Child.Identity[:])
	h.Write(r.Child.Start[:])
	h.Write(r.Child.End[:])
	// Home leads every supported key except planning expiry, where the
	// deadline precedes it. That index alone requires filtering by home.
	for _, prefix := range [...]byte{requestledger.StoragePrefix, requestledger.PlanningExpiryStoragePrefix, requestledger.IssuerHighwaterStoragePrefix, requestledger.IssuerSequenceStoragePrefix, requestledger.OpenRequestStoragePrefix} {
		if err := ctx.Err(); err != nil {
			return err
		}
		lower, upper := &scratch.lower, &scratch.upper
		lower[0], upper[0] = prefix, prefix+1
		lo, hi := lower[:1], upper[:1]
		if prefix != requestledger.PlanningExpiryStoragePrefix {
			lo = append(lo, r.Child.Start[:]...)
			if r.Child.End != (requestledger.LedgerHome{}) {
				upper[0] = prefix
				hi = append(hi, r.Child.End[:]...)
			}
		}
		var err error
		scratch.overflow, err = snap.RangeBoundsRawBuffer(lo, hi, scratch.overflow[:0], false, func(key, value []byte) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			var err error
			switch prefix {
			case requestledger.StoragePrefix:
				err = scan.observe(key, value)
			case requestledger.PlanningExpiryStoragePrefix:
				_, home, _, e := requestledger.OpenPlanningExpiryKey(key)
				if e != nil || !r.Parent.contains(home) {
					return ErrStateCorrupt
				}
				if !r.Child.contains(home) {
					return nil
				}
				err = scan.observePlanningExpiry(key, value)
			case requestledger.IssuerHighwaterStoragePrefix:
				err = scan.observeIssuerHighwater(key, value)
			case requestledger.IssuerSequenceStoragePrefix:
				err = scan.observeIssuerSequence(key, value)
			case requestledger.OpenRequestStoragePrefix:
				err = scan.observeOpenRequest(key, value)
			default:
				return ErrStateCorrupt
			}
			if err != nil {
				return err
			}
			binary.LittleEndian.PutUint64(frame[:8], uint64(len(key)))
			binary.LittleEndian.PutUint64(frame[8:], uint64(len(value)))
			h.Write(frame[:])
			h.Write(key)
			h.Write(value)
			if sink != nil {
				return sink(key, value)
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
	if err := scan.finishRows(); err != nil {
		return err
	}
	r.Rows, r.ResidentBytes, r.ReservedBytes, r.AckRows, r.AckBytes = scan.rows, scan.resident, scan.reserved, scan.ackRows, scan.ackBytes
	r.OpenRequests = scan.actualOpenRequests
	h.Sum(r.Digest[:0])
	return ctx.Err()
}
