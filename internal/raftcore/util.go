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
	"fmt"
	upstream "go.etcd.io/raft/v3"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	pb "go.etcd.io/raft/v3/raftpb"
)

func IsLocalMsg(t pb.MessageType) bool           { return upstream.IsLocalMsg(t) }
func IsResponseMsg(t pb.MessageType) bool        { return upstream.IsResponseMsg(t) }
func DescribeConfChange(c pb.ConfChangeI) string { return upstream.DescribeConfChange(c) }
func IsLocalMsgTarget(id uint64) bool {
	return id == LocalAppendThread || id == LocalApplyThread
}

// voteResponseType maps vote and prevote message types to their corresponding responses.
func voteRespMsgType(msgt pb.MessageType) pb.MessageType {
	switch msgt {
	case pb.MsgVote:
		return pb.MsgVoteResp
	case pb.MsgPreVote:
		return pb.MsgPreVoteResp
	default:
		panic(fmt.Sprintf("not a vote message: %s", msgt))
	}
}

type entryEncodingSize uint64

func entryEncodedSize(ent *pb.Entry) int {
	if ent == nil {
		return 0
	}
	if len(ent.ProtoReflect().GetUnknown()) != 0 {
		return proto.Size(ent)
	}
	var n int
	if ent.Type != nil {
		n += 1 + protowire.SizeVarint(uint64(*ent.Type))
	}
	if ent.Term != nil {
		n += 1 + protowire.SizeVarint(*ent.Term)
	}
	if ent.Index != nil {
		n += 1 + protowire.SizeVarint(*ent.Index)
	}
	if ent.Data != nil {
		n += 1 + protowire.SizeBytes(len(ent.Data))
	}
	return n
}

func entsSize(ents []*pb.Entry) entryEncodingSize {
	var size entryEncodingSize
	for _, ent := range ents {
		size += entryEncodingSize(entryEncodedSize(ent))
	}
	return size
}

// limitSize returns the longest prefix of the given entries slice, such that
// its total byte size does not exceed maxSize. Always returns a non-empty slice
// if the input is non-empty, so, as an exception, if the size of the first
// entry exceeds maxSize, a non-empty slice with just this entry is returned.
func limitSize(ents []*pb.Entry, maxSize entryEncodingSize) []*pb.Entry {
	if len(ents) == 0 {
		return ents
	}
	size := entryEncodingSize(entryEncodedSize(ents[0]))
	for limit := 1; limit < len(ents); limit++ {
		size += entryEncodingSize(entryEncodedSize(ents[limit]))
		if size > maxSize {
			return ents[:limit]
		}
	}
	return ents
}

// entryPayloadSize represents the size of one or more entries' payloads.
// Notably, it does not depend on its Index or Term. Entries with empty
// payloads, like those proposed after a leadership change, are considered
// to be zero size.
type entryPayloadSize uint64

// payloadSize is the size of the payload of the provided entry.
func payloadSize(e *pb.Entry) entryPayloadSize {
	return entryPayloadSize(len(e.GetData()))
}

// payloadsSize is the size of the payloads of the provided entries.
func payloadsSize(ents []*pb.Entry) entryPayloadSize {
	var s entryPayloadSize
	for _, e := range ents {
		s += payloadSize(e)
	}
	return s
}

func assertConfStatesEquivalent(l Logger, cs1, cs2 *pb.ConfState) {
	err := cs1.Equivalent(cs2)
	if err == nil {
		return
	}
	l.Panic(err)
}

// extend appends vals to the given dst slice. It differs from the standard
// slice append only in the way it allocates memory. If cap(dst) is not enough
// for appending the values, precisely size len(dst)+len(vals) is allocated.
//
// Use this instead of standard append in situations when this is the last
// append to dst, so there is no sense in allocating more than needed.
func extend(dst, vals []*pb.Entry) []*pb.Entry {
	need := len(dst) + len(vals)
	if need <= cap(dst) {
		return append(dst, vals...) // does not allocate
	}
	buf := make([]*pb.Entry, need, need) // allocates precisely what's needed
	copy(buf, dst)
	copy(buf[len(dst):], vals)
	return buf
}
