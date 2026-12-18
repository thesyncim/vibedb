package raftmodel

import (
	"bytes"
	"sync/atomic"

	"go.etcd.io/raft/v3"
)

// The owner normally issues one 16-byte context and joins concurrent
// readers to that round. A retained completion must outlive the next input.
type readSlot struct {
	context  [16]byte
	issue    readIssue
	outcome  [1]ReadOutcome
	borrowed atomic.Bool
}

func (n *Node) issueSingle(ctx []byte, term uint64) bool {
	if !n.async || len(ctx) != 16 || n.PendingReads() != 0 {
		return false
	}
	if n.single == nil {
		n.single = new(readSlot)
	}
	s := n.single
	if s.borrowed.Load() {
		return false
	}
	copy(s.context[:], ctx)
	n.readSeq++
	s.issue = readIssue{term: term, incarnation: n.incarnation, context: s.context[:], sequence: n.readSeq}
	n.readBytes += len(ctx)
	n.raw.ReadIndex(s.issue.context)
	return true
}

// On an overlapping issue, a leadership change, an unexpected response
// or a delayed apply, transfer the issue unchanged into normal processing.
// The core can still reference its bytes, so abandon this slot.
func (n *Node) expandSingle() {
	if s := n.single; s != nil && s.issue.context != nil {
		k, _ := makeReadContextKey(s.issue.context)
		n.issuedReads[k] = s.issue
		n.single = nil
	}
}

func (n *Node) finishSingle(states []raft.ReadState) ([]ReadOutcome, bool) {
	s := n.single
	if s == nil || s.issue.context == nil {
		return nil, false
	}
	status := n.raw.BasicStatus()
	if s.issue.term == status.GetTerm() && s.issue.incarnation == n.incarnation && status.RaftState == raft.StateLeader && status.Lead == n.id {
		if len(states) == 0 {
			return nil, true
		}
		if len(states) == 1 && states[0].Index != 0 && states[0].Index <= n.published.Applied && bytes.Equal(states[0].RequestCtx, s.context[:]) {
			s.outcome[0] = ReadOutcome{Barrier: ReadBarrier{Context: s.context[:], Index: states[0].Index, Term: s.issue.term, Incarnation: s.issue.incarnation}, slot: s}
			s.issue = readIssue{}
			n.readBytes -= len(s.context)
			s.borrowed.Store(true)
			return s.outcome[:], true
		}
	}
	n.expandSingle()
	return nil, false
}

// ReleaseReadOutcomes ends the caller's ownership after the final waiter
// has consumed the result. Callers retaining results can omit this call.
func ReleaseReadOutcomes(out []ReadOutcome) {
	if len(out) == 1 && out[0].slot != nil {
		s := out[0].slot
		if &s.outcome[0] == &out[0] {
			s.outcome[0] = ReadOutcome{}
			s.borrowed.Store(false)
		}
	}
}
