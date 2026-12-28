// Copyright 2024 The etcd Authors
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

//go:build !with_tla

// Adapted for VibeDB from etcd/raft v3.7.0. See docs/provenance.md.
package raft

import (
	"go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"
)

const StateTraceDeployed = false

type TraceLogger interface{}

type TracingEvent struct{}

func (*raft) traceInitState() {}

func (*raft) traceReady() {}

func (*raft) traceCommit() {}

func (*raft) traceReplicate(...*raftpb.Entry) {}

func (*raft) traceBecomeFollower() {}

func (*raft) traceBecomeCandidate() {}

func (*raft) traceBecomeLeader() {}

func (*raft) traceChangeConfEvent(raftpb.ConfChangeI) {}

func (*raft) traceConfChangeEvent(tracker.Config) {}

func (*raft) traceSendMessage(*raftpb.Message) {}

func (*raft) traceReceiveMessage(*raftpb.Message) {}
