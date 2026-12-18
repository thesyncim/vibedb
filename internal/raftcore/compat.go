// Copyright 2015 The etcd Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Adapted for VibeDB from etcd/raft v3.7.0. See docs/provenance.md.
package raft

import (
	upstream "go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
)

type Logger = upstream.Logger
type Storage = upstream.Storage
type Ready = upstream.Ready
type SoftState = upstream.SoftState
type ReadState = upstream.ReadState
type SnapshotStatus = upstream.SnapshotStatus

const SnapshotFailure = upstream.SnapshotFailure

var (
	ErrCompacted                      = upstream.ErrCompacted
	ErrUnavailable                    = upstream.ErrUnavailable
	ErrSnapshotTemporarilyUnavailable = upstream.ErrSnapshotTemporarilyUnavailable
)

func IsEmptyHardState(s *pb.HardState) bool { return upstream.IsEmptyHardState(s) }
func IsEmptySnap(s *pb.Snapshot) bool       { return upstream.IsEmptySnap(s) }
func isHardStateEqual(a, b *pb.HardState) bool {
	return a.GetTerm() == b.GetTerm() && a.GetVote() == b.GetVote() && a.GetCommit() == b.GetCommit()
}

func confChangeToMsg(c pb.ConfChangeI) (*pb.Message, error) {
	typ, data, err := pb.MarshalConfChange(c)
	if err != nil {
		return nil, err
	}
	return &pb.Message{Type: pb.MsgProp.Enum(), Entries: []*pb.Entry{{Type: typ.Enum(), Data: data}}}, nil
}

type ReadOnlyOption = upstream.ReadOnlyOption
