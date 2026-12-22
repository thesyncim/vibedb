package raftmodel

import (
	"encoding/binary"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
)

// Replicas of one group apply the same entries, so at one applied index they
// hold the same data-chain digest. The chain covers every row change since the
// group began: replicas that ever diverged differ at every later index.
//
// The leader picks a check index among entries it is just appending and names
// it in those append messages. Every replica notes its digest when it applies
// exactly that entry and returns it in its next append response. An idle group
// compares its last index through the quiescence handshake. No message is sent
// for the comparison and nothing runs between messages.

// ReplicaDigest is a prefix of a data-chain digest. It detects accidental
// divergence between authenticated members, not a forgery.
type ReplicaDigest [16]byte

const (
	// DigestRequestBytes is an append message's context: the check index.
	DigestRequestBytes = 8
	// DigestReportBytes is an append response's context: the check index and
	// the sender's digest there, zero if it had already applied past it.
	DigestReportBytes = DigestRequestBytes + len(ReplicaDigest{})

	// digestCheckEntries paces checks of a busy group.
	digestCheckEntries = 64
	// digestAbandonEntries ends a check that a lagging replica has not
	// answered. A stopped replica holds up no check past its pace.
	digestAbandonEntries = 256 * digestCheckEntries
)

// MemberDigest is one replica's digest at a check index.
type MemberDigest struct {
	Member uint64
	Digest ReplicaDigest
}

// ReplicaDivergence reports replicas whose digests differ at one index.
type ReplicaDivergence struct {
	// FirstIndex and Index are the first and latest check index at which the
	// replicas differed; Checks counts the differing checks.
	FirstIndex, Index uint64
	Checks            uint64
	// Digests holds every known digest at Index, the leader's included.
	Digests []MemberDigest
	// Divergent are the members that differ from a majority of the voters. It
	// is empty while no majority agrees: then nobody can tell who is right.
	Divergent []uint64
}

// ReplicaDigestStatus is the leader's view of its replicas' digests.
type ReplicaDigestStatus struct {
	// Compared is the latest index at which every voter held one digest.
	Compared uint64
	// Divergence is immutable, and nil while no difference is known.
	Divergence *ReplicaDivergence
}

type replicaDigests struct {
	status  ReplicaDigestStatus
	changed func(*ReplicaDivergence)

	// The leader's current check, in the term it was started.
	term, index uint64
	own         ReplicaDigest
	ownKnown    bool
	reports     []MemberDigest // peers' answers; a zero digest is a miss
	context     []byte         // the request; queued messages share it

	// The index this replica was last asked about, and its answer.
	askedBy, askedTerm, askedIndex uint64
	answer                         ReplicaDigest
	answered, answerDue            bool
}

func digestPrefix(digest [32]byte) ReplicaDigest { return ReplicaDigest(digest[:16]) }

// DigestStatus returns the outcome of the checks this Node ran as leader in
// its latest leading term.
func (n *Node) DigestStatus() ReplicaDigestStatus { return n.digests.status }

// ObserveDivergence calls changed whenever the known divergence changes, with
// nil when it ends. The call runs on the Node's owner and must not block.
func (n *Node) ObserveDivergence(changed func(*ReplicaDivergence)) { n.digests.changed = changed }

// AttachDigest adds the current check to an outbound append message, or this
// replica's answer to an append response. The message may stay queued: its
// context is never written again.
func (n *Node) AttachDigest(message *pb.Message) {
	if n == nil {
		return
	}
	d := &n.digests
	switch message.GetType() {
	case pb.MsgApp:
		entries := message.GetEntries()
		if len(entries) == 0 {
			return
		}
		d.start(n, message.GetTerm(), entries[len(entries)-1].GetIndex())
		if d.index == 0 || d.term != message.GetTerm() || d.reported(message.GetTo()) {
			return
		}
		if d.context == nil {
			d.context = binary.BigEndian.AppendUint64(make([]byte, 0, DigestRequestBytes), d.index)
		}
		message.Context = d.context
	case pb.MsgAppResp:
		if !d.answerDue || message.GetTo() != d.askedBy || message.GetTerm() != d.askedTerm {
			return
		}
		d.answerDue = false
		answer := binary.BigEndian.AppendUint64(make([]byte, 0, DigestReportBytes), d.askedIndex)
		message.Context = append(answer, d.answer[:]...)
	}
}

// ValidDigestContext reports whether context is empty or a canonical digest
// request or report for a message of the given type. A request may arrive
// without entries: the transport strips those the receiver already applied.
func ValidDigestContext(kind pb.MessageType, context []byte) bool {
	if len(context) == 0 {
		return true
	}
	switch kind {
	case pb.MsgApp:
		return len(context) == DigestRequestBytes && binary.BigEndian.Uint64(context) != 0
	case pb.MsgAppResp:
		return len(context) == DigestReportBytes && binary.BigEndian.Uint64(context) != 0
	}
	return false
}

// receiveDigest consumes a validated inbound request or report.
func (n *Node) receiveDigest(message *pb.Message) {
	if kind := message.GetType(); (kind == pb.MsgApp || kind == pb.MsgHeartbeat) &&
		n.digests.index != 0 && message.GetTerm() > n.digests.term {
		n.digests.reset() // another replica leads now
	}
	context := message.GetContext()
	if len(context) == 0 {
		return
	}
	switch message.GetType() {
	case pb.MsgApp:
		n.digests.request(n, message.GetFrom(), message.GetTerm(), binary.BigEndian.Uint64(context))
	case pb.MsgAppResp:
		n.digests.report(n, message.GetFrom(), message.GetTerm(), binary.BigEndian.Uint64(context),
			ReplicaDigest(context[DigestRequestBytes:]))
	}
}

// start opens a check at last, the newest entry being appended, unless the
// current one is still useful.
func (d *replicaDigests) start(n *Node, term, last uint64) {
	if last <= n.published.Applied {
		return
	}
	if d.term == term && d.index != 0 {
		if last < d.index+digestCheckEntries ||
			last < d.index+digestAbandonEntries && !d.differs() && d.awaiting(n) {
			return
		}
	}
	d.open(n, term, last)
}

// open ends the current check and starts another.
func (d *replicaDigests) open(n *Node, term, index uint64) {
	if d.term != term {
		d.reset()
	} else if d.differs() && !d.complete(n) {
		d.setDivergence(d.divergence(n)) // a stopped replica may never settle who is right
	}
	d.term, d.index, d.ownKnown, d.context = term, index, false, nil
	d.reports = d.reports[:0]
}

// reset forgets what an earlier leading term found.
func (d *replicaDigests) reset() {
	d.setDivergence(nil)
	d.status.Compared = 0
	d.index, d.ownKnown = 0, false
}

// followRole forgets a known divergence once this replica no longer leads:
// the finding is then the next leader's to make.
func (d *replicaDigests) followRole(n *Node) {
	if d.status.Divergence != nil && n.raw.BasicStatus().RaftState != raft.StateLeader {
		d.reset()
	}
}

func (d *replicaDigests) setDivergence(found *ReplicaDivergence) {
	if d.status.Divergence == found {
		return
	}
	d.status.Divergence = found
	if d.changed != nil {
		d.changed(found)
	}
}

func (d *replicaDigests) reported(member uint64) bool {
	for i := range d.reports {
		if d.reports[i].Member == member {
			return true
		}
	}
	return false
}

// complete reports whether every other voter answered the current check.
func (d *replicaDigests) complete(n *Node) bool {
	if !d.ownKnown {
		return false
	}
	for _, voter := range n.published.ConfState.GetVoters() {
		if voter != n.id && !d.reported(voter) {
			return false
		}
	}
	return true
}

// awaiting reports whether a running voter may still answer the check.
func (d *replicaDigests) awaiting(n *Node) bool {
	for _, voter := range n.published.ConfState.GetVoters() {
		if voter == n.id || d.reported(voter) {
			continue
		}
		if progress, found := n.Progress(voter); found && progress.RecentActive {
			return true
		}
	}
	return !d.ownKnown
}

func (d *replicaDigests) request(n *Node, leader, term, index uint64) {
	if term < d.askedTerm {
		return
	}
	if term != d.askedTerm || leader != d.askedBy || index != d.askedIndex {
		d.askedBy, d.askedTerm, d.askedIndex = leader, term, index
		d.answer, d.answered = ReplicaDigest{}, false
		if applied := n.published.Applied; index <= applied {
			if index == applied {
				d.answer = digestPrefix(n.published.DataChainDigest)
			}
			d.answered = true
		}
	}
	d.answerDue = d.answered
}

func (d *replicaDigests) report(n *Node, member, term, index uint64, digest ReplicaDigest) {
	if d.index == 0 || term != d.term || index != d.index || d.reported(member) {
		return
	}
	d.reports = append(d.reports, MemberDigest{member, digest})
	d.evaluate(n)
}

// applied observes consecutive applied entries that end at last. digests holds
// one digest per entry.
func (d *replicaDigests) applied(n *Node, last uint64, digests [][32]byte) {
	first := last + 1 - uint64(len(digests))
	if !d.ownKnown && d.index >= first && d.index <= last {
		d.own, d.ownKnown = digestPrefix(digests[d.index-first]), true
		d.evaluate(n)
	}
	if d.askedIndex != 0 && !d.answered && d.askedIndex <= last {
		if d.askedIndex >= first { // else a snapshot skipped it
			d.answer = digestPrefix(digests[d.askedIndex-first])
		}
		d.answered, d.answerDue = true, true
	}
}

// differs reports whether an answer contradicts this replica's own digest.
func (d *replicaDigests) differs() bool {
	if !d.ownKnown {
		return false
	}
	for _, report := range d.reports {
		if report.Digest != d.own && report.Digest != (ReplicaDigest{}) {
			return true
		}
	}
	return false
}

// evaluate concludes the check: a difference as soon as a majority tells who
// is right, whoever has yet to answer, and agreement once every voter did.
func (d *replicaDigests) evaluate(n *Node) {
	if !d.ownKnown {
		return
	}
	if d.differs() {
		if found := d.divergence(n); len(found.Divergent) != 0 || d.complete(n) {
			d.setDivergence(found)
		}
		return
	}
	if !d.complete(n) {
		return
	}
	for _, report := range d.reports {
		if report.Digest == (ReplicaDigest{}) {
			return // a replica missed the index: nothing was compared
		}
	}
	d.status.Compared = d.index
	d.setDivergence(nil)
}

// divergence describes the difference the answers so far show.
func (d *replicaDigests) divergence(n *Node) *ReplicaDivergence {
	found := &ReplicaDivergence{FirstIndex: d.index, Index: d.index, Checks: 1}
	if last := d.status.Divergence; last != nil {
		found.FirstIndex, found.Checks = last.FirstIndex, last.Checks
		if last.Index != d.index {
			found.Checks++
		}
	}
	found.Digests = append(make([]MemberDigest, 0, 1+len(d.reports)), MemberDigest{n.id, d.own})
	for _, report := range d.reports {
		if report.Digest != (ReplicaDigest{}) {
			found.Digests = append(found.Digests, report)
		}
	}
	found.Divergent = divergentMembers(found.Digests, n.published.ConfState.GetVoters())
	return found
}

// divergentMembers names the members that differ from the digest a majority
// of voters holds, or none when no digest has a majority.
func divergentMembers(digests []MemberDigest, voters []uint64) (divergent []uint64) {
	for _, candidate := range digests {
		votes := 0
		for _, voter := range voters {
			for _, held := range digests {
				if held.Member == voter && held.Digest == candidate.Digest {
					votes++
				}
			}
		}
		if votes <= len(voters)/2 {
			continue
		}
		for _, held := range digests {
			if held.Digest != candidate.Digest {
				divergent = append(divergent, held.Member)
			}
		}
		return divergent
	}
	return nil
}

// DigestAt returns this replica's digest if index is exactly its applied
// index. The quiescence handshake uses it to compare an idle group.
func (n *Node) DigestAt(index uint64) (ReplicaDigest, bool) {
	if n == nil || index == 0 || n.published.Applied != index {
		return ReplicaDigest{}, false
	}
	return digestPrefix(n.published.DataChainDigest), true
}

// ObserveIdleDigest compares a voter's digest at index, the leader's applied
// index in an idle group.
func (n *Node) ObserveIdleDigest(member, term, index uint64, digest ReplicaDigest) {
	own, ok := n.DigestAt(index)
	if !ok || digest == (ReplicaDigest{}) {
		return
	}
	d := &n.digests
	if d.term != term || d.index != index {
		d.open(n, term, index)
	}
	d.own, d.ownKnown = own, true
	d.report(n, member, term, index, digest)
}
