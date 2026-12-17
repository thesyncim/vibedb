package replicatedstate

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"hash"

	"github.com/thesyncim/vibedb/internal/routegate"
	"github.com/thesyncim/vibedb/store/durable"
)

// RequestLedgerSplitJournal resides in a third, private opaque table. The
// transfer worker supplies the expected successor bindings and an independent
// secret from outside the stage directory. Never share a journal across jobs.
type RequestLedgerSplitJournal struct {
	Table       *durable.Table
	Left, Right Binding
	Key         [32]byte
}

func (j *RequestLedgerSplitJournal) valid(a, b *durable.Table) bool {
	return j != nil && j.Table != nil && j.Table != a && j.Table != b && !j.Table.SyncsDeferred() &&
		j.Key != ([32]byte{}) && j.Left.validate() == nil && j.Right.validate() == nil && j.Left.GroupID != j.Right.GroupID
}

func (j *RequestLedgerSplitJournal) accepts(source Binding) bool {
	for _, target := range [...]*Binding{&j.Left, &j.Right} {
		if source.ClusterID != target.ClusterID || source.ClusterIncarnation != target.ClusterIncarnation ||
			source.TopologyRecoveryEpoch != target.TopologyRecoveryEpoch || source.GroupID == target.GroupID {
			return false
		}
	}
	return true
}

var splitJournalKey = []byte("vibedb/request-ledger/checkpoint/v1")

type splitSeal struct {
	applied uint64
	id      routegate.Identity
}

// This cache belongs to one worker. It is never serialized. A restart,
// changed generation, new handle or different authenticated image forces
// full revalidation before the private tables may be used.
type splitVerified struct {
	source      *Machine
	tables      [2]*durable.Table
	generations [2]uint64
	pair        RequestLedgerSplitPair
}

func (s *splitJournalScratch) remember(m *Machine, p *RequestLedgerSplitPair, a, b *durable.Table) {
	s.verified = splitVerified{source: m, tables: [2]*durable.Table{a, b}, generations: [2]uint64{a.Generation(), b.Generation()}, pair: *p}
}

func (s *splitJournalScratch) matches(m *Machine, p *RequestLedgerSplitPair, a, b *durable.Table) bool {
	v := &s.verified
	return v.source == m && v.tables == [2]*durable.Table{a, b} && v.pair == *p && v.generations == [2]uint64{a.Generation(), b.Generation()}
}

type splitJournalScratch struct {
	verified      splitVerified
	recoveredSeal splitSeal
	keyID         [32]byte
	mac           hash.Hash
	frame         [splitJournalRecordBytes]byte
}

const splitJournalImageBytes = 8 + 2*32 + 3*96 + 2*(32+6*8)
const splitJournalBodyBytes = splitJournalImageBytes + 8 + 32 + 32 + 2*8 + 4*32
const splitJournalRecordBytes = splitJournalBodyBytes + sha256.Size

// A fixed-size record in one atomic Put. The two image digests bind the
// complete source fence. No hidden process state is needed after a restart.
func (j *RequestLedgerSplitJournal) seal(pair *RequestLedgerSplitPair, seal splitSeal, scratch *splitJournalScratch) {
	frame := &scratch.frame
	buf := binary.LittleEndian.AppendUint64(frame[:0], pair.Left.Fence.Applied)
	for _, b := range [...]*Binding{&j.Left, &j.Right} {
		digest := SplitCaptureBindingDigest(*b)
		buf = append(buf, digest[:]...)
	}
	for _, r := range [...]*RequestLedgerRange{&pair.Left.Parent, &pair.Left.Child, &pair.Right.Child} {
		buf = append(buf, r.Identity[:]...)
		buf = append(buf, r.Start[:]...)
		buf = append(buf, r.End[:]...)
	}
	for _, im := range [...]*RequestLedgerSplitImage{&pair.Left, &pair.Right} {
		buf = append(buf, im.Digest[:]...)
		for _, v := range [...]uint64{im.Rows, im.ResidentBytes, im.ReservedBytes, im.AckRows, im.AckBytes, im.OpenRequests} {
			buf = binary.LittleEndian.AppendUint64(buf, v)
		}
	}
	buf = binary.LittleEndian.AppendUint64(buf, seal.applied)
	buf = append(buf, seal.id[:]...)
	f := &pair.Left.Fence
	binding := SplitCaptureBindingDigest(f.Binding)
	buf = append(buf, binding[:]...)
	buf = binary.LittleEndian.AppendUint64(buf, f.LastTerm)
	buf = binary.LittleEndian.AppendUint64(buf, f.ReplicaSetVersion)
	buf = append(buf, f.RelationManifestDigest[:]...)
	buf = append(buf, f.LastEntryDigest[:]...)
	buf = append(buf, f.DataChainDigest[:]...)
	buf = append(buf, f.SnapshotBaseDigest[:]...)
	keyID := sha256.Sum256(j.Key[:])
	if scratch.mac == nil || scratch.keyID != keyID {
		scratch.mac = hmac.New(sha256.New, j.Key[:])
		scratch.keyID = keyID
	}
	mac := scratch.mac
	mac.Reset()
	mac.Write(splitJournalKey)
	mac.Write(buf)
	mac.Sum(buf)
}

func (j *RequestLedgerSplitJournal) publish(pair *RequestLedgerSplitPair, seal splitSeal, scratch *splitJournalScratch) error {
	var prev [splitJournalRecordBytes]byte
	j.seal(pair, seal, scratch)
	frame := &scratch.frame
	raw, found, err := j.Table.AppendRaw(prev[:0], splitJournalKey)
	if err != nil {
		return err
	}
	if !found || !hmac.Equal(raw, frame[:]) {
		if _, err := j.Table.Put(splitJournalKey, frame[:]); err != nil {
			return err
		}
	}
	return j.Table.Flush()
}

// RecoverRequestLedgerSplit reopens the last complete checkpoint under the
// expected successor identities. An unsealed image requires the exact source
// cut. A sealed image survives later control entries while the original
// permanent drain remains active. A restart always verifies both tables.
func (m *Machine) RecoverRequestLedgerSplit(ctx context.Context, j *RequestLedgerSplitJournal, lhs, rhs *durable.Table, scratch *RequestLedgerSplitScratch) (RequestLedgerSplitPair, error) {
	return m.recoverLedgerSplit(ctx, j, lhs, rhs, scratch, splitExact)
}

type splitCheck uint8

const (
	splitExact splitCheck = iota
	splitPrivateCopy
	splitFreeze
)

func (m *Machine) recoverLedgerSplit(ctx context.Context, j *RequestLedgerSplitJournal, lhs, rhs *durable.Table, scratch *RequestLedgerSplitScratch, check splitCheck) (RequestLedgerSplitPair, error) {
	var zero, p RequestLedgerSplitPair
	if m == nil || ctx == nil || lhs == nil || rhs == nil || lhs == rhs || scratch == nil || !j.valid(lhs, rhs) || lhs.SyncsDeferred() || rhs.SyncsDeferred() {
		return zero, ErrRequestLedgerRead
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	var frame [splitJournalRecordBytes]byte
	raw, found, err := j.Table.AppendRaw(frame[:0], splitJournalKey)
	if err != nil {
		return zero, err
	}
	if !found || len(raw) != splitJournalRecordBytes {
		return zero, ErrInconsistentSnapshot
	}
	// Re-encode the fixed-size fields below against the expected destination
	// identities. Never use an untrusted count to allocate or drive a scan.
	buf := raw[8+2*32:]
	for _, r := range [...]*RequestLedgerRange{&p.Left.Parent, &p.Left.Child, &p.Right.Child} {
		copy(r.Identity[:], buf[:32])
		copy(r.Start[:], buf[32:64])
		copy(r.End[:], buf[64:96])
		buf = buf[96:]
	}
	p.Right.Parent = p.Left.Parent
	m.mu.RLock()
	fence := m.transactionRecoveryFenceLocked()
	m.mu.RUnlock()
	tail := raw[splitJournalImageBytes:]
	seal := splitSeal{applied: binary.LittleEndian.Uint64(tail)}
	copy(seal.id[:], tail[8:40])
	fence.Applied = binary.LittleEndian.Uint64(raw[:8])
	fence.LastTerm = binary.LittleEndian.Uint64(tail[72:])
	fence.ReplicaSetVersion = binary.LittleEndian.Uint64(tail[80:])
	copy(fence.RelationManifestDigest[:], tail[88:120])
	copy(fence.LastEntryDigest[:], tail[120:152])
	copy(fence.DataChainDigest[:], tail[152:184])
	copy(fence.SnapshotBaseDigest[:], tail[184:216])
	for _, im := range [...]*RequestLedgerSplitImage{&p.Left, &p.Right} {
		im.Fence = fence
		copy(im.Digest[:], buf[:32])
		buf = buf[32:]
		for _, v := range [...]*uint64{&im.Rows, &im.ResidentBytes, &im.ReservedBytes, &im.AckRows, &im.AckBytes, &im.OpenRequests} {
			*v = binary.LittleEndian.Uint64(buf)
			buf = buf[8:]
		}
	}
	j.seal(&p, seal, &scratch.journal)
	expected := &scratch.journal.frame
	if !hmac.Equal(expected[:], raw) || !j.accepts(fence.Binding) || !p.valid() {
		return zero, ErrInconsistentSnapshot
	}
	cached := scratch.journal.matches(m, &p, lhs, rhs)
	if !cached {
		if err := p.verifyTables(ctx, lhs, rhs, scratch); err != nil {
			return zero, err
		}
	}
	// Source writes during the six private copies must not force a restart.
	// Only the worker that verified this checkpoint may use the older cut,
	// and only to build non-serving roots. Final release still authenticates
	// the frozen source and reconciles every changed image.
	if check == splitPrivateCopy && cached {
		return p, nil
	}
	if err := m.checkSplitState(ctx, &p, seal, check == splitFreeze && cached); err != nil {
		return zero, err
	}
	scratch.journal.remember(m, &p, lhs, rhs)
	scratch.journal.recoveredSeal = seal
	return p, nil
}
