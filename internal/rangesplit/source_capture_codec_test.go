package rangesplit

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibejson"
)

func TestSourceCaptureBinaryFormatBoundsAliasesAndAllocations(t *testing.T) {
	capture, _, _, document := newSourceCaptureEncodedEntry(t)
	var key [8]byte
	key[7] = 3
	raw, found, err := capture.target.Table.AppendRaw(nil, key[:])
	if err != nil || !found {
		t.Fatalf("read found=%v err=%v", found, err)
	}

	logicalBytes := len("row") + len(document)
	wantPhysical := sourceCaptureEntryFixedBytes + sourceCaptureTransitionHeaderBytes +
		logicalBytes
	bound, err := capture.MaxEncodedBytes(replicatedstate.TransitionCaptureBounds{
		Transitions: 1, KeyBytes: uint64(len("row")), AfterBytes: uint64(len(document)),
	})
	if err != nil || bound != wantPhysical || len(raw) != wantPhysical {
		t.Fatalf("bound=%d physical=%d want=%d err=%v", bound, len(raw), wantPhysical, err)
	}
	if _, err := capture.MaxEncodedBytes(replicatedstate.TransitionCaptureBounds{
		Transitions: replicatedstate.MaxDistinctMutations + 1,
	}); !errors.Is(err, ErrSourceCapture) {
		t.Fatalf("excess transitions error=%v", err)
	}
	if _, err := capture.MaxEncodedBytes(replicatedstate.TransitionCaptureBounds{
		KeyBytes: math.MaxUint64,
	}); !errors.Is(err, ErrSourceCapture) {
		t.Fatalf("overflow error=%v", err)
	}

	var workspace SourceCaptureWorkspace
	record, err := capture.decodeEntry(raw, &workspace)
	if err != nil || len(record.Transitions) != 1 {
		t.Fatalf("decode transitions=%d err=%v", len(record.Transitions), err)
	}
	transition := record.Transitions[0]
	if cap(record.Transitions) != len(record.Transitions) ||
		cap(transition.Key) != len(transition.Key) ||
		cap(transition.After) != len(transition.After) || transition.Before != nil {
		t.Fatalf("unclamped decode transitions=%d/%d key=%d/%d after=%d/%d before=%v",
			len(record.Transitions), cap(record.Transitions), len(transition.Key), cap(transition.Key),
			len(transition.After), cap(transition.After), transition.Before)
	}
	keyOffset := sourceCaptureEntryFixedBytes + sourceCaptureTransitionHeaderBytes
	if &transition.Key[0] != &raw[keyOffset] ||
		&transition.After[0] != &raw[keyOffset+len(transition.Key)] {
		t.Fatal("decoded transition does not borrow the input envelope")
	}
	next := raw[keyOffset+len(transition.Key)]
	grown := append(transition.Key, 0xff)
	if len(grown) != len(transition.Key)+1 || raw[keyOffset+len(transition.Key)] != next {
		t.Fatal("appending a cap-clamped key changed adjacent envelope bytes")
	}
	raw[keyOffset] ^= 0x20
	if transition.Key[0] != raw[keyOffset] {
		t.Fatal("borrowed key did not follow input lifetime")
	}
	raw[keyOffset] ^= 0x20

	if _, err := capture.decodeEntry(raw, &workspace); err != nil {
		t.Fatal(err)
	}
	var allocationErr error
	allocations := testing.AllocsPerRun(1000, func() {
		_, allocationErr = capture.decodeEntry(raw, &workspace)
	})
	if allocationErr != nil || allocations != 0 {
		t.Fatalf("warmed decode allocations=%f err=%v", allocations, allocationErr)
	}
	t.Logf("source capture bytes: logical=%d physical=%d ratio=%.2f",
		logicalBytes, len(raw), float64(len(raw))/float64(logicalBytes))
}

func TestMaximumSourceCaptureRecordBytesExactAndBounded(t *testing.T) {
	got, err := MaximumSourceCaptureRecordBytes(3, 11, 101, 211)
	want := sourceCaptureEntryFixedBytes +
		3*sourceCaptureTransitionHeaderBytes + 211
	if err != nil || got != want {
		t.Fatalf("maximum record bytes = %d,%v; want %d", got, err, want)
	}
	for _, limits := range [][4]int{
		{}, {0, 1, 1, 1}, {1, 0, 1, 1}, {1, 1, 0, 1}, {1, 1, 1, 0},
		{math.MaxInt, 2, 1, 1}, {math.MaxInt, 1, 2, 1},
		{1, 1, 1, math.MaxInt},
	} {
		if _, err := MaximumSourceCaptureRecordBytes(
			limits[0], limits[1], limits[2], limits[3],
		); !errors.Is(err, ErrSourceCapture) {
			t.Fatalf("limits %v error = %v, want ErrSourceCapture", limits, err)
		}
	}
	capped, err := MaximumSourceCaptureRecordBytes(3, 11, 101, replication.MaxCommandBytes+1)
	if want := sourceCaptureEntryFixedBytes + 3*sourceCaptureTransitionHeaderBytes +
		3*(11+101); err != nil || capped != want {
		t.Fatalf("command-capped maximum = %d,%v; want %d", capped, err, want)
	}
	commandCapped, err := MaximumSourceCaptureRecordBytes(
		replicatedstate.MaxDistinctMutations, replication.MaxMutationKeyBytes,
		replication.MaxMutationValueBytes, replication.MaxCommandBytes+1,
	)
	if want := sourceCaptureEntryFixedBytes +
		int(replicatedstate.MaxDistinctMutations)*sourceCaptureTransitionHeaderBytes +
		replication.MaxCommandBytes; err != nil || commandCapped != want {
		t.Fatalf("command ceiling = %d,%v; want %d", commandCapped, err, want)
	}
	for _, bounds := range []replicatedstate.TransitionCaptureBounds{
		{Transitions: 3, KeyBytes: 211},
		{Transitions: 3, KeyBytes: 11, AfterBytes: 200},
		{Transitions: 3, BeforeBytes: 3 * 101, AfterBytes: 211},
	} {
		exact, exactErr := (&SourceCapture{}).MaxEncodedBytes(bounds)
		if exactErr != nil || exact > got {
			t.Fatalf("actual bound %+v = %d,%v exceeds provision %d", bounds, exact, exactErr, got)
		}
	}
}

func TestMaximumSourceCaptureRecordBytesMatchesArtifactHostileBound(t *testing.T) {
	got, err := MaximumSourceCaptureRecordBytes(
		replicatedstate.MaxDistinctMutations,
		replication.MaxMutationKeyBytes,
		replication.MaxMutationValueBytes,
		replication.MaxCommandBytes,
	)
	legacyBound := replication.MaxCommandBytes + replicatedstate.MaxDistinctMutations*56 + 264
	if err != nil || got != legacyBound || got > replicatedstate.MaxTransitionCaptureRecordBytes {
		t.Fatalf("legacy capture bound = %d, %v; want %d within artifact bound %d", got, err,
			legacyBound, replicatedstate.MaxTransitionCaptureRecordBytes)
	}
}

func TestSourceCaptureBinaryPhysicalBytesExcludeBeforePayload(t *testing.T) {
	for _, documentBytes := range []int{256, 1 << 10, 8 << 10} {
		t.Run(fmt.Sprintf("documents_%d", documentBytes), func(t *testing.T) {
			partitioner, err := NewPartitioner(
				testSplitPlan(t, "node-b"), "docs", []string{"/tenant", "/sequence"},
				distribution.DefaultVirtualBucketBits,
			)
			if err != nil {
				t.Fatal(err)
			}
			fixture := newSourceCaptureFixture(t, partitioner)
			if _, err := fixture.machine.InstallSnapshot(fixture.bootstrap); err != nil {
				t.Fatal(err)
			}
			fixture.clientEpoch = fixture.openSession(
				t, 2, []byte("tenant"), sourceCaptureID(20),
			)
			capture, err := NewSourceCapture(partitioner, "split-capture", fixture.capture)
			if err != nil {
				t.Fatal(err)
			}
			if err := fixture.machine.BeginTransitionCapture(capture); err != nil {
				t.Fatal(err)
			}
			before := sizedSourceCaptureDocument(documentBytes, 'a')
			after := sizedSourceCaptureDocument(128, 'b')
			before, err = vibejson.AppendCanonicalize(nil, before)
			if err != nil {
				t.Fatal(err)
			}
			after, err = vibejson.AppendCanonicalize(nil, after)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := fixture.machine.ApplyNormal(
				sourceCaptureMeta(3), fixture.command(2, replication.Mutation{
					Kind: replication.MutationPut, Key: []byte("row"), Value: before,
				}),
			); err != nil {
				t.Fatal(err)
			}
			if _, err := fixture.machine.ApplyNormal(
				sourceCaptureMeta(4), fixture.command(3, replication.Mutation{
					Kind: replication.MutationPut, Key: []byte("row"), Value: after,
				}),
			); err != nil {
				t.Fatal(err)
			}
			var key [8]byte
			key[7] = 4
			raw, found, err := fixture.capture.AppendRaw(nil, key[:])
			if err != nil || !found {
				t.Fatalf("read found=%v err=%v", found, err)
			}
			logical := len("row") + len(after)
			wantPhysical := logical + sourceCaptureEntryFixedBytes +
				sourceCaptureTransitionHeaderBytes
			bound, err := capture.MaxEncodedBytes(replicatedstate.TransitionCaptureBounds{
				Transitions: 1,
				KeyBytes:    uint64(len("row")),
				BeforeBytes: uint64(len(before)),
				AfterBytes:  uint64(len(after)),
			})
			if err != nil || bound != wantPhysical || len(raw) != wantPhysical {
				t.Fatalf("logical=%d physical=%d bound=%d want=%d err=%v",
					logical, len(raw), bound, wantPhysical, err)
			}
			record, err := capture.decodeEntry(raw, &SourceCaptureWorkspace{})
			if err != nil || len(record.Transitions) != 1 ||
				!exactBeforeWitness(partitioner, record.Transitions[0].BeforeWitness, before) ||
				!bytes.Equal(record.Transitions[0].After, after) {
				t.Fatalf("round trip transitions=%d witness=%+v before=%d after=%d err=%v",
					len(record.Transitions), record.Transitions[0].BeforeWitness,
					len(before), len(after), err)
			}
			t.Logf("source capture bytes: before=%d after=%d logical=%d physical=%d ratio=%.3f",
				len(before), len(after), logical, len(raw), float64(len(raw))/float64(logical))
		})
	}
}

func sizedSourceCaptureDocument(size int, fill byte) []byte {
	prefix := []byte(`{"tenant":"acme","sequence":8,"payload":"`)
	suffix := []byte(`"}`)
	document := make([]byte, 0, size)
	document = append(document, prefix...)
	document = append(document, bytes.Repeat([]byte{fill}, size-len(prefix)-len(suffix))...)
	document = append(document, suffix...)
	return document
}

func TestSourceCaptureBinaryMultipleTransitionsAndWorkspaceRelease(t *testing.T) {
	capture, _, readWorkspace, document := newSourceCaptureEncodedEntry(t, "a", "b")
	raw := bytes.Clone(readWorkspace.raw)
	var workspace SourceCaptureWorkspace
	record, err := capture.decodeEntry(raw, &workspace)
	if err != nil || len(record.Transitions) != 2 ||
		!bytes.Equal(record.Transitions[0].Key, []byte("a")) ||
		!bytes.Equal(record.Transitions[1].Key, []byte("b")) {
		t.Fatalf("multi-transition decode=%+v err=%v", record.Transitions, err)
	}
	wantBytes := sourceCaptureEntryFixedBytes + 2*sourceCaptureTransitionHeaderBytes +
		len("a") + len("b") + 2*len(document)
	if len(raw) != wantBytes {
		t.Fatalf("multi-transition bytes=%d want=%d", len(raw), wantBytes)
	}
	for index, transition := range capture.encode.transitions[:cap(capture.encode.transitions)] {
		if transition.Key != nil || transition.Before != nil ||
			transition.BeforeWitness != (TailBeforeWitness{}) || transition.After != nil {
			t.Fatalf("encoder retained transition %d: %+v", index, transition)
		}
	}

	cursor := sourceCaptureEntryFixedBytes
	frameEnds := make([]int, 0, len(record.Transitions))
	keyOffsets := make([]int, 0, len(record.Transitions))
	for range record.Transitions {
		header := raw[cursor : cursor+sourceCaptureTransitionHeaderBytes]
		keyBytes := int(binary.LittleEndian.Uint32(header[4:8]))
		beforeBytes := int(binary.LittleEndian.Uint32(header[8:12]))
		afterBytes := int(binary.LittleEndian.Uint32(header[12:16]))
		cursor += sourceCaptureTransitionHeaderBytes
		keyOffsets = append(keyOffsets, cursor)
		_ = beforeBytes
		cursor += keyBytes + afterBytes
		frameEnds = append(frameEnds, cursor)
	}

	single := bytes.Clone(raw[:frameEnds[0]])
	binary.LittleEndian.PutUint32(single[12:16], uint32(len(single)))
	binary.LittleEndian.PutUint32(single[16:20], 1)
	singleRecord := record
	singleRecord.Transitions = record.Transitions[:1]
	var hashWorkspace SourceCaptureWorkspace
	digest := capture.hashEntry(&singleRecord, &hashWorkspace)
	copy(single[216:248], digest[:])
	singleDecoded, err := capture.decodeEntry(single, &workspace)
	if err != nil || len(singleDecoded.Transitions) != 1 || cap(singleDecoded.Transitions) != 1 {
		t.Fatalf("single decode transitions=%d/%d err=%v",
			len(singleDecoded.Transitions), cap(singleDecoded.Transitions), err)
	}
	for index, transition := range workspace.transitions[:cap(workspace.transitions)] {
		if index == 0 {
			continue
		}
		if transition.Key != nil || transition.Before != nil ||
			transition.BeforeWitness != (TailBeforeWitness{}) || transition.After != nil {
			t.Fatalf("decoder retained stale transition %d: %+v", index, transition)
		}
	}

	outOfOrder := bytes.Clone(raw)
	outOfOrder[keyOffsets[1]] = outOfOrder[keyOffsets[0]]
	badRecord := record
	badRecord.Transitions = append([]TailTransition(nil), record.Transitions...)
	badRecord.Transitions[1].Key = outOfOrder[keyOffsets[1] : keyOffsets[1]+1]
	digest = capture.hashEntry(&badRecord, &hashWorkspace)
	copy(outOfOrder[216:248], digest[:])
	if _, err := capture.decodeEntry(outOfOrder, &SourceCaptureWorkspace{}); !errors.Is(err, ErrSourceCapture) {
		t.Fatalf("out-of-order transitions with valid digest error=%v", err)
	}
}

func TestSourceCaptureLateWitnessFailureReleasesBorrowedMutations(t *testing.T) {
	partitioner, err := NewPartitioner(
		testSplitPlan(t, "node-b"), "docs", []string{"/tenant", "/sequence"},
		distribution.DefaultVirtualBucketBits,
	)
	if err != nil {
		t.Fatal(err)
	}
	fixture := newSourceCaptureFixture(t, partitioner)
	if _, err := fixture.machine.InstallSnapshot(fixture.bootstrap); err != nil {
		t.Fatal(err)
	}
	fixture.clientEpoch = fixture.openSession(t, 2, []byte("tenant"), sourceCaptureID(20))
	valid := documentForChild(t, partitioner, 0)
	invalid, canonicalErr := vibejson.AppendCanonicalize(
		nil, []byte(`{"payload":"valid-json-without-placement-columns"}`),
	)
	if canonicalErr != nil {
		t.Fatal(canonicalErr)
	}
	if _, err := fixture.machine.ApplyNormal(
		sourceCaptureMeta(3), fixture.command(2,
			replication.Mutation{Kind: replication.MutationPut, Key: []byte("a"), Value: valid},
			replication.Mutation{Kind: replication.MutationPut, Key: []byte("b"), Value: invalid},
		),
	); err != nil {
		t.Fatal(err)
	}
	after := documentForChild(t, partitioner, 1)
	capture, err := NewSourceCapture(partitioner, "split-capture", fixture.capture)
	if err != nil || fixture.machine.BeginTransitionCapture(capture) != nil {
		t.Fatal(err)
	}
	_, err = fixture.machine.ApplyNormal(
		sourceCaptureMeta(4), fixture.command(3,
			replication.Mutation{Kind: replication.MutationPut, Key: []byte("a"), Value: after},
			replication.Mutation{Kind: replication.MutationPut, Key: []byte("b"), Value: valid},
		),
	)
	if !errors.Is(err, ErrSourceCapture) && !errors.Is(err, replicatedstate.ErrTransitionCapture) {
		t.Fatalf("late placement error=%v", err)
	}
	if len(capture.encode.transitions) != 0 || capture.encode.record.Transitions != nil {
		t.Fatalf("retained active transitions after error: %+v", capture.encode.transitions)
	}
	for index, transition := range capture.encode.transitions[:cap(capture.encode.transitions)] {
		if transition.Key != nil || transition.Before != nil || transition.After != nil ||
			transition.BeforeWitness != (TailBeforeWitness{}) {
			t.Fatalf("retained borrowed transition %d after error: %+v", index, transition)
		}
	}
}

func TestSourceCaptureBinaryRejectsTruncationAndNoncanonicalFrames(t *testing.T) {
	capture, _, _, _ := newSourceCaptureEncodedEntry(t)
	var entryKey [8]byte
	entryKey[7] = 3
	entry, found, err := capture.target.Table.AppendRaw(nil, entryKey[:])
	if err != nil || !found {
		t.Fatalf("entry read found=%v err=%v", found, err)
	}
	var headerKey [8]byte
	header, found, err := capture.target.Table.AppendRaw(nil, headerKey[:])
	if err != nil || !found {
		t.Fatalf("header read found=%v err=%v", found, err)
	}
	for end := 0; end < len(entry); end++ {
		if _, err := capture.decodeEntry(entry[:end], &SourceCaptureWorkspace{}); !errors.Is(err, ErrSourceCapture) {
			t.Fatalf("entry prefix %d/%d error=%v", end, len(entry), err)
		}
		if end >= sourceCaptureEntryFixedBytes {
			candidate := bytes.Clone(entry[:end])
			binary.LittleEndian.PutUint32(candidate[12:16], uint32(len(candidate)))
			if _, err := capture.decodeEntry(candidate, &SourceCaptureWorkspace{}); !errors.Is(err, ErrSourceCapture) {
				t.Fatalf("reframed entry prefix %d/%d error=%v", end, len(entry), err)
			}
		}
	}
	for end := 0; end < len(header); end++ {
		if _, _, err := capture.decodeHeader(header[:end], &SourceCaptureWorkspace{}); !errors.Is(err, ErrSourceCapture) {
			t.Fatalf("header prefix %d/%d error=%v", end, len(header), err)
		}
		if end >= sourceCaptureHeaderFixedBytes {
			candidate := bytes.Clone(header[:end])
			binary.LittleEndian.PutUint32(candidate[12:16], uint32(len(candidate)))
			binary.LittleEndian.PutUint32(candidate[16:20], uint32(len(candidate)-sourceCaptureHeaderFixedBytes))
			if _, _, err := capture.decodeHeader(candidate, &SourceCaptureWorkspace{}); !errors.Is(err, ErrSourceCapture) {
				t.Fatalf("reframed header prefix %d/%d error=%v", end, len(header), err)
			}
		}
	}

	entryCases := []struct {
		name   string
		mutate func([]byte) []byte
	}{
		{"magic", func(raw []byte) []byte { raw[0] ^= 1; return raw }},
		{"format", func(raw []byte) []byte { binary.LittleEndian.PutUint16(raw[8:10], 1); return raw }},
		{"kind", func(raw []byte) []byte { raw[10] = sourceCaptureHeaderKind; return raw }},
		{"envelope_reserved", func(raw []byte) []byte { raw[11] = 1; return raw }},
		{"total", func(raw []byte) []byte { binary.LittleEndian.PutUint32(raw[12:16], uint32(len(raw)-1)); return raw }},
		{"entry_reserved", func(raw []byte) []byte { raw[20] = 1; return raw }},
		{"count", func(raw []byte) []byte {
			binary.LittleEndian.PutUint32(raw[16:20], replicatedstate.MaxDistinctMutations+1)
			return raw
		}},
		{"digest", func(raw []byte) []byte { raw[216] ^= 1; return raw }},
		{"presence_zero", func(raw []byte) []byte { raw[sourceCaptureEntryFixedBytes] = 0; return raw }},
		{"presence_unknown", func(raw []byte) []byte { raw[sourceCaptureEntryFixedBytes] |= 4; return raw }},
		{"transition_reserved", func(raw []byte) []byte { raw[sourceCaptureEntryFixedBytes+1] = 1; return raw }},
		{"key_absent", func(raw []byte) []byte {
			binary.LittleEndian.PutUint32(raw[sourceCaptureEntryFixedBytes+4:], 0)
			return raw
		}},
		{"absent_before_has_bytes", func(raw []byte) []byte {
			binary.LittleEndian.PutUint32(raw[sourceCaptureEntryFixedBytes+8:], 1)
			return raw
		}},
		{"present_after_has_no_bytes", func(raw []byte) []byte {
			binary.LittleEndian.PutUint32(raw[sourceCaptureEntryFixedBytes+12:], 0)
			return raw
		}},
		{"trailing", func(raw []byte) []byte {
			raw = append(raw, 0)
			binary.LittleEndian.PutUint32(raw[12:16], uint32(len(raw)))
			return raw
		}},
	}
	for _, test := range entryCases {
		t.Run("entry_"+test.name, func(t *testing.T) {
			candidate := test.mutate(bytes.Clone(entry))
			if _, err := capture.decodeEntry(candidate, &SourceCaptureWorkspace{}); !errors.Is(err, ErrSourceCapture) {
				t.Fatalf("error=%v", err)
			}
		})
	}
	headerCases := []struct {
		name   string
		mutate func([]byte)
	}{
		{"format", func(raw []byte) { binary.LittleEndian.PutUint16(raw[8:10], 1) }},
		{"reserved", func(raw []byte) { raw[20] = 1 }},
		{"collection_length", func(raw []byte) { binary.LittleEndian.PutUint32(raw[16:20], 0) }},
		{"digest", func(raw []byte) { raw[184] ^= 1 }},
	}
	for _, test := range headerCases {
		t.Run("header_"+test.name, func(t *testing.T) {
			candidate := bytes.Clone(header)
			test.mutate(candidate)
			if _, _, err := capture.decodeHeader(candidate, &SourceCaptureWorkspace{}); !errors.Is(err, ErrSourceCapture) {
				t.Fatalf("error=%v", err)
			}
		})
	}
	var decodeWorkspace SourceCaptureWorkspace
	record, err := capture.decodeEntry(entry, &decodeWorkspace)
	if err != nil {
		t.Fatal(err)
	}
	assertWitnessRejected := func(
		name string,
		decoder *SourceCapture,
		witness TailBeforeWitness,
	) {
		t.Run(name, func(t *testing.T) {
			candidate := bytes.Clone(entry)
			header := candidate[sourceCaptureEntryFixedBytes : sourceCaptureEntryFixedBytes+sourceCaptureTransitionHeaderBytes]
			if witness.Present {
				header[0] |= sourceCaptureBeforePresent
			} else {
				header[0] &^= sourceCaptureBeforePresent
			}
			binary.LittleEndian.PutUint32(header[8:12], witness.DocumentBytes)
			copy(header[16:24], witness.Point[:])
			copy(header[24:56], witness.Digest[:])
			candidateRecord := record
			candidateRecord.Transitions = append([]TailTransition(nil), record.Transitions...)
			candidateRecord.Transitions[0].BeforeWitness = witness
			var hashWorkspace SourceCaptureWorkspace
			digest := decoder.hashEntry(&candidateRecord, &hashWorkspace)
			copy(candidate[216:248], digest[:])
			if _, err := decoder.decodeEntry(candidate, &SourceCaptureWorkspace{}); !errors.Is(err, ErrSourceCapture) {
				t.Fatalf("validly checksummed malformed witness error=%v", err)
			}
		})
	}
	assertWitnessRejected("absent_nonzero_point", capture, TailBeforeWitness{
		Point: distribution.KeyspacePoint{1},
	})
	assertWitnessRejected("absent_nonzero_digest", capture, TailBeforeWitness{
		Digest: [sha256.Size]byte{1},
	})
	assertWitnessRejected("present_zero_length", capture, TailBeforeWitness{
		Present: true, Point: distribution.KeyspacePoint{1}, Digest: [sha256.Size]byte{1},
	})
	assertWitnessRejected("present_zero_digest", capture, TailBeforeWitness{
		Present: true, Point: distribution.KeyspacePoint{1}, DocumentBytes: 1,
	})
	partialPartitioner, partialErr := NewPartitioner(
		testSplitPlanWithNeighbor(t, "node-c"), "docs", []string{"/tenant", "/sequence"},
		distribution.DefaultVirtualBucketBits,
	)
	if partialErr != nil {
		t.Fatal(partialErr)
	}
	partialCapture, partialErr := NewSourceCapture(
		partialPartitioner, "split-capture", capture.target.Table,
	)
	if partialErr != nil {
		t.Fatal(partialErr)
	}
	assertWitnessRejected("present_outside_source", partialCapture, TailBeforeWitness{
		Present: true, Point: distribution.KeyspacePoint{0x80}, DocumentBytes: 1,
		Digest: [sha256.Size]byte{1},
	})
	invalidDocument := bytes.Clone(entry)
	transitionHeader := invalidDocument[sourceCaptureEntryFixedBytes:]
	keyBytes := int(binary.LittleEndian.Uint32(transitionHeader[4:8]))
	beforeBytes := int(binary.LittleEndian.Uint32(transitionHeader[8:12]))
	afterBytes := int(binary.LittleEndian.Uint32(transitionHeader[12:16]))
	afterStart := sourceCaptureEntryFixedBytes + sourceCaptureTransitionHeaderBytes +
		keyBytes
	_ = beforeBytes
	invalidDocument[afterStart] = 'x'
	badRecord := record
	badRecord.Transitions = []TailTransition{{
		Key:           invalidDocument[sourceCaptureEntryFixedBytes+sourceCaptureTransitionHeaderBytes : sourceCaptureEntryFixedBytes+sourceCaptureTransitionHeaderBytes+keyBytes],
		BeforeWitness: record.Transitions[0].BeforeWitness,
		After:         invalidDocument[afterStart : afterStart+afterBytes],
	}}
	var hashWorkspace SourceCaptureWorkspace
	digest := capture.hashEntry(&badRecord, &hashWorkspace)
	copy(invalidDocument[216:248], digest[:])
	if _, err := capture.decodeEntry(invalidDocument, &SourceCaptureWorkspace{}); !errors.Is(err, ErrSourceCapture) {
		t.Fatalf("invalid embedded document with valid digest error=%v", err)
	}
	if _, err := capture.decodeEntry([]byte(`[2,"json-envelope"]`), &SourceCaptureWorkspace{}); !errors.Is(err, ErrSourceCapture) {
		t.Fatalf("JSON envelope error=%v", err)
	}
}
