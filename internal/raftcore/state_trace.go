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

//go:build with_tla

// Adapted for VibeDB from etcd/raft v3.7.0. See docs/provenance.md.
package raft

import (
	"strconv"
	"time"

	upstream "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"
)

const StateTraceDeployed = true

type stateMachineEventType int

const (
	rsmInitState stateMachineEventType = iota
	rsmBecomeCandidate
	rsmBecomeFollower
	rsmBecomeLeader
	rsmCommit
	rsmReplicate
	rsmChangeConf
	rsmApplyConfChange
	rsmReady
	rsmSendAppendEntriesRequest
	rsmReceiveAppendEntriesRequest
	rsmSendAppendEntriesResponse
	rsmReceiveAppendEntriesResponse
	rsmSendRequestVoteRequest
	rsmReceiveRequestVoteRequest
	rsmSendRequestVoteResponse
	rsmReceiveRequestVoteResponse
	rsmSendSnapshot
	rsmReceiveSnapshot
)

func (e stateMachineEventType) String() string {
	return []string{
		"InitState",
		"BecomeCandidate",
		"BecomeFollower",
		"BecomeLeader",
		"Commit",
		"Replicate",
		"ChangeConf",
		"ApplyConfChange",
		"Ready",
		"SendAppendEntriesRequest",
		"ReceiveAppendEntriesRequest",
		"SendAppendEntriesResponse",
		"ReceiveAppendEntriesResponse",
		"SendRequestVoteRequest",
		"ReceiveRequestVoteRequest",
		"SendRequestVoteResponse",
		"ReceiveRequestVoteResponse",
		"SendSnapshot",
		"ReceiveSnapshot",
	}[e]
}

const (
	ConfChangeAddNewServer string = "AddNewServer"
	ConfChangeRemoveServer string = "RemoveServer"
	ConfChangeAddLearner   string = "AddLearner"
)

type TracingEvent = upstream.TracingEvent
type TracingState = upstream.TracingState
type TracingMessage = upstream.TracingMessage
type SingleConfChange = upstream.SingleConfChange
type TracingConfChange = upstream.TracingConfChange

func (r *raft) tracingState() TracingState {
	hs := r.hardState()
	return TracingState{
		Term:   hs.GetTerm(),
		Vote:   strconv.FormatUint(hs.GetVote(), 10),
		Commit: hs.GetCommit(),
	}
}

func makeTracingMessage(m *raftpb.Message) *TracingMessage {
	if m == nil {
		return nil
	}

	logTerm := m.GetLogTerm()
	entries := len(m.GetEntries())
	index := m.GetIndex()
	if m.GetType() == raftpb.MsgSnap {
		index = 0
		logTerm = 0
		entries = int(m.GetSnapshot().GetMetadata().GetIndex())
	}
	return &TracingMessage{
		Type:        m.GetType().String(),
		Term:        m.GetTerm(),
		From:        strconv.FormatUint(m.GetFrom(), 10),
		To:          strconv.FormatUint(m.GetTo(), 10),
		EntryLength: entries,
		LogTerm:     logTerm,
		Index:       index,
		Commit:      m.GetCommit(),
		Vote:        strconv.FormatUint(m.GetVote(), 10),
		Reject:      m.GetReject(),
		RejectHint:  m.GetRejectHint(),
	}
}

type TraceLogger interface {
	TraceEvent(*TracingEvent)
}

func (r *raft) traceEvent(evt stateMachineEventType, m *raftpb.Message, change *TracingConfChange) {
	if r.traceLogger == nil {
		return
	}

	event := &TracingEvent{
		Name:    evt.String(),
		NodeID:  strconv.FormatUint(r.id, 10),
		State:   r.tracingState(),
		LogSize: r.raftLog.lastIndex(),
		Conf:    [2][]string{formatConf(r.trk.Voters[0].Slice()), formatConf(r.trk.Voters[1].Slice())},
		Role:    r.state.String(),
		Message: makeTracingMessage(m),
	}
	// Properties is part of the upstream trace format. Build it only for
	// events that carry a configuration change or append progress.
	if change != nil {
		event.Properties = map[string]any{"cc": change}
	} else if evt == rsmSendAppendEntriesRequest && m.GetType() == raftpb.MsgApp {
		if progress, ok := r.trk.Progress[m.GetFrom()]; ok {
			event.Properties = map[string]any{"match": progress.Match, "next": progress.Next}
		}
	}
	r.traceLogger.TraceEvent(event)
}

func formatConf(s []uint64) []string {
	if s == nil {
		return []string{}
	}

	r := make([]string, len(s))
	for i, v := range s {
		r[i] = strconv.FormatUint(v, 10)
	}
	return r
}

// Use following helper functions to trace specific state and/or
// transition at corresponding code lines
func (r *raft) traceInitState() {
	if r.traceLogger == nil {
		return
	}

	r.traceEvent(rsmInitState, nil, nil)
}

func (r *raft) traceReady() {
	r.traceEvent(rsmReady, nil, nil)
}

func (r *raft) traceCommit() {
	r.traceEvent(rsmCommit, nil, nil)
}

func (r *raft) traceReplicate(es ...*raftpb.Entry) {
	for i := range es {
		if es[i].GetType() == raftpb.EntryNormal {
			r.traceEvent(rsmReplicate, nil, nil)
		}
	}
}

func (r *raft) traceBecomeFollower() {
	r.traceEvent(rsmBecomeFollower, nil, nil)
}

func (r *raft) traceBecomeCandidate() {
	r.traceEvent(rsmBecomeCandidate, nil, nil)
}

func (r *raft) traceBecomeLeader() {
	r.traceEvent(rsmBecomeLeader, nil, nil)
}

func (r *raft) traceChangeConfEvent(cci raftpb.ConfChangeI) {
	if r.traceLogger == nil {
		return
	}
	cc2 := cci.AsV2()
	cc := &TracingConfChange{
		Changes: []SingleConfChange{},
		NewConf: []string{},
	}
	for _, c := range cc2.Changes {
		switch c.GetType() {
		case raftpb.ConfChangeAddNode:
			cc.Changes = append(cc.Changes, SingleConfChange{
				NodeID: strconv.FormatUint(c.GetNodeId(), 10),
				Action: ConfChangeAddNewServer,
			})
		case raftpb.ConfChangeRemoveNode:
			cc.Changes = append(cc.Changes, SingleConfChange{
				NodeID: strconv.FormatUint(c.GetNodeId(), 10),
				Action: ConfChangeRemoveServer,
			})
		case raftpb.ConfChangeAddLearnerNode:
			cc.Changes = append(cc.Changes, SingleConfChange{
				NodeID: strconv.FormatUint(c.GetNodeId(), 10),
				Action: ConfChangeAddLearner,
			})
		}
	}

	if len(cc.Changes) == 0 {
		return
	}

	r.traceEvent(rsmChangeConf, nil, cc)
}

func (r *raft) traceConfChangeEvent(cfg tracker.Config) {
	if r.traceLogger == nil {
		return
	}

	cc := &TracingConfChange{
		Changes: []SingleConfChange{},
		NewConf: formatConf(cfg.Voters[0].Slice()),
	}

	r.traceEvent(rsmApplyConfChange, nil, cc)
}

func (r *raft) traceSendMessage(m *raftpb.Message) {
	if r.traceLogger == nil {
		return
	}

	var evt stateMachineEventType
	switch m.GetType() {
	case raftpb.MsgApp, raftpb.MsgHeartbeat, raftpb.MsgSnap:
		evt = rsmSendAppendEntriesRequest
	case raftpb.MsgAppResp, raftpb.MsgHeartbeatResp:
		evt = rsmSendAppendEntriesResponse
	case raftpb.MsgVote:
		evt = rsmSendRequestVoteRequest
	case raftpb.MsgVoteResp:
		evt = rsmSendRequestVoteResponse
	default:
		return
	}

	r.traceEvent(evt, m, nil)
}

func (r *raft) traceReceiveMessage(m *raftpb.Message) {
	if r.traceLogger == nil {
		return
	}

	var evt stateMachineEventType
	switch m.GetType() {
	case raftpb.MsgApp, raftpb.MsgHeartbeat, raftpb.MsgSnap:
		evt = rsmReceiveAppendEntriesRequest
	case raftpb.MsgAppResp, raftpb.MsgHeartbeatResp:
		evt = rsmReceiveAppendEntriesResponse
	case raftpb.MsgVote:
		evt = rsmReceiveRequestVoteRequest
	case raftpb.MsgVoteResp:
		evt = rsmReceiveRequestVoteResponse
	default:
		return
	}

	time.Sleep(time.Millisecond) // sleep 1ms to reduce time shift impact accross node
	r.traceEvent(evt, m, nil)
}
