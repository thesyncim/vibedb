package raftmember

import "github.com/thesyncim/vibedb/internal/raftmodel"

// DigestAt returns this replica's digest if index is exactly its applied index.
func (runtime *Runtime) DigestAt(index uint64) (raftmodel.ReplicaDigest, bool) {
	if runtime == nil || runtime.node == nil {
		return raftmodel.ReplicaDigest{}, false
	}
	return runtime.node.DigestAt(index)
}

// ObserveIdleDigest compares a voter's digest in an idle group this replica
// leads.
func (runtime *Runtime) ObserveIdleDigest(member, term, index uint64, digest raftmodel.ReplicaDigest) {
	if runtime != nil && runtime.node != nil {
		runtime.node.ObserveIdleDigest(member, term, index, digest)
	}
}

// ObserveDivergence reports changes of the divergence this replica knows of as
// leader; see raftmodel.Node.
func (runtime *Runtime) ObserveDivergence(changed func(*raftmodel.ReplicaDivergence)) {
	if runtime != nil && runtime.node != nil {
		runtime.node.ObserveDivergence(changed)
	}
}

// DigestStatus returns the outcome of this replica's digest checks as leader.
func (runtime *Runtime) DigestStatus() raftmodel.ReplicaDigestStatus {
	if runtime == nil || runtime.node == nil {
		return raftmodel.ReplicaDigestStatus{}
	}
	return runtime.node.DigestStatus()
}
