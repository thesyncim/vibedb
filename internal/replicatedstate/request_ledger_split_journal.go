package replicatedstate

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"hash"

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

type splitJournalScratch struct {
	keyID [32]byte
	mac   hash.Hash
	frame [splitJournalRecordBytes]byte
}

const splitJournalBodyBytes = 8 + 2*32 + 3*96 + 2*(32+6*8)
const splitJournalRecordBytes = splitJournalBodyBytes + sha256.Size

// A fixed-size record in one atomic Put. The two image digests bind the
// complete source fence. No hidden process state is needed after a restart.
func (j *RequestLedgerSplitJournal) seal(pair *RequestLedgerSplitPair, scratch *splitJournalScratch) {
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

func (j *RequestLedgerSplitJournal) publish(pair *RequestLedgerSplitPair, scratch *splitJournalScratch) error {
	var prev [splitJournalRecordBytes]byte
	j.seal(pair, scratch)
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
// expected successor identities. A source advance or a crash between either
// stage flush and journal publication requires a new checkpoint. The stages
// remain reusable. This check is not a replicated source freeze.
func (m *Machine) RecoverRequestLedgerSplit(ctx context.Context, j *RequestLedgerSplitJournal, lhs, rhs *durable.Table, scratch *RequestLedgerSplitScratch) (RequestLedgerSplitPair, error) {
	var zero, p RequestLedgerSplitPair
	if m == nil || ctx == nil || lhs == nil || rhs == nil || lhs == rhs || scratch == nil || !j.valid(lhs, rhs) {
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
	for _, im := range [...]*RequestLedgerSplitImage{&p.Left, &p.Right} {
		im.Fence = fence
		copy(im.Digest[:], buf[:32])
		buf = buf[32:]
		for _, v := range [...]*uint64{&im.Rows, &im.ResidentBytes, &im.ReservedBytes, &im.AckRows, &im.AckBytes, &im.OpenRequests} {
			*v = binary.LittleEndian.Uint64(buf)
			buf = buf[8:]
		}
	}
	j.seal(&p, &scratch.journal)
	expected := &scratch.journal.frame
	if !hmac.Equal(expected[:], raw) || !j.accepts(fence.Binding) {
		return zero, ErrInconsistentSnapshot
	}
	if err := m.CheckRequestLedgerSplit(ctx, &p, lhs, rhs, scratch); err != nil {
		return zero, err
	}
	return p, nil
}
