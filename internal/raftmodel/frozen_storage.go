package raftmodel

import (
	"errors"
	"math"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// ErrStorageFrozen reports a FreezeStorage request that the Node cannot honor:
// it is not pipelined, already frozen, or the view is not a coherent log.
var ErrStorageFrozen = errors.New("raftmodel: storage view freeze rejected")

// FrozenLog is an immutable copy of a StableStore's Raft-visible stable log:
// the base (First-1, BaseTerm) and the borrowed entry vector First..Last. The
// entries and their Data must never be mutated; a StableStore that hands them
// out must treat them as published (copy-on-write) values, exactly as its own
// Entries results.
type FrozenLog struct {
	First    uint64
	Last     uint64
	BaseTerm uint64
	Entries  []*pb.Entry
}

type frozenStorage struct {
	view *FrozenLog
}

// FreezeStorage serves every later RawNode storage read from view instead of
// the StableStore until ThawStorage. It exists for an owner that must hand the
// StableStore to a maintenance worker (which then holds the store's locks and
// fences across disk I/O) while the owner keeps ticking, stepping messages and
// heartbeating. The owner must keep the StableStore's stable log unchanged for
// the whole frozen window: no persistence may complete (Raft then never asks
// for an index outside view), and the view must equal the store's log at the
// freeze. A pipelined Node is required; a synchronous Node persists inline.
func (n *Node) FreezeStorage(view FrozenLog) error {
	if n == nil || !n.async || n.frozen == nil || n.frozen.view != nil {
		return ErrStorageFrozen
	}
	if view.First == 0 || view.Last == math.MaxUint64 || view.Last+1 < view.First ||
		uint64(len(view.Entries)) != view.Last+1-view.First {
		return ErrStorageFrozen
	}
	for offset, entry := range view.Entries {
		if entry == nil || entry.GetIndex() != view.First+uint64(offset) {
			return ErrStorageFrozen
		}
	}
	frozen := view
	frozen.Entries = view.Entries[:len(view.Entries):len(view.Entries)]
	n.frozen.view = &frozen
	return nil
}

// ThawStorage returns RawNode storage reads to the StableStore.
func (n *Node) ThawStorage() {
	if n != nil && n.frozen != nil {
		n.frozen.view = nil
	}
}

// StorageFrozen reports whether RawNode storage reads are served by a view.
func (n *Node) StorageFrozen() bool {
	return n != nil && n.frozen != nil && n.frozen.view != nil
}

func (n *Node) storageLastIndex() (uint64, error) {
	if view := n.frozen.frozenView(); view != nil {
		return view.Last, nil
	}
	return n.stable.LastIndex()
}

func (f *frozenStorage) frozenView() *FrozenLog {
	if f == nil {
		return nil
	}
	return f.view
}

// FirstIndex implements raft.Storage.
func (s recoveryStorage) FirstIndex() (uint64, error) {
	if view := s.frozen.frozenView(); view != nil {
		return view.First, nil
	}
	return s.StableStore.FirstIndex()
}

// LastIndex implements raft.Storage.
func (s recoveryStorage) LastIndex() (uint64, error) {
	if view := s.frozen.frozenView(); view != nil {
		return view.Last, nil
	}
	return s.StableStore.LastIndex()
}

// Term implements raft.Storage.
func (s recoveryStorage) Term(index uint64) (uint64, error) {
	view := s.frozen.frozenView()
	if view == nil {
		return s.StableStore.Term(index)
	}
	base := view.First - 1
	switch {
	case index == base:
		return view.BaseTerm, nil
	case index < base:
		return 0, raft.ErrCompacted
	case index > view.Last:
		return 0, raft.ErrUnavailable
	}
	return view.Entries[index-view.First].GetTerm(), nil
}

// Entries implements raft.Storage with the same bounds and size contract as
// the StableStore: at least one entry, then as many as fit maxSize.
func (s recoveryStorage) Entries(lo, hi, maxSize uint64) ([]*pb.Entry, error) {
	view := s.frozen.frozenView()
	if view == nil {
		return s.StableStore.Entries(lo, hi, maxSize)
	}
	if lo < view.First {
		return nil, raft.ErrCompacted
	}
	if hi < lo || hi > view.Last+1 {
		return nil, raft.ErrUnavailable
	}
	if lo == hi {
		return nil, nil
	}
	selected := view.Entries[lo-view.First : hi-view.First]
	limit := 1
	size := uint64(proto.Size(selected[0]))
	for limit < len(selected) {
		next := uint64(proto.Size(selected[limit]))
		if size > math.MaxUint64-next || size+next > maxSize {
			break
		}
		size += next
		limit++
	}
	return selected[:limit:limit], nil
}
