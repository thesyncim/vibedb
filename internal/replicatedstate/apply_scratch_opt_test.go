package replicatedstate

import (
	"bytes"
	"testing"

	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replication"
)

func TestApplyNormalBatchScratchResetParityAndGCSafety(t *testing.T) {
	t.Run("logicalOverlayReuseParity", func(t *testing.T) {
		var reused logicalOverlay
		for round := range 5 {
			var fresh logicalOverlay
			reused.reset(nil)
			fresh.reset(nil)
			count := 32 - round*4
			for i := range count {
				key := []byte{0, 'k', byte(round), byte(i), 0xff}
				val := bytes.Repeat([]byte{byte('a' + (i+round)%26)}, 128+i*7)
				if err := reused.record(key, val, false); err != nil {
					t.Fatal(err)
				}
				if err := fresh.record(key, val, false); err != nil {
					t.Fatal(err)
				}
			}
			markReused := reused.mark()
			markFresh := fresh.mark()
			tmpKey := []byte{0, 't', 'm', 'p', byte(round)}
			if err := reused.record(tmpKey, []byte(`{"rollback":true}`), false); err != nil {
				t.Fatal(err)
			}
			if err := fresh.record(tmpKey, []byte(`{"rollback":true}`), false); err != nil {
				t.Fatal(err)
			}
			reused.rollback(markReused)
			fresh.rollback(markFresh)

			if reused.netDocuments != fresh.netDocuments || reused.netBytes != fresh.netBytes {
				t.Fatalf("round %d net mismatch: reused=(%d,%d) fresh=(%d,%d)",
					round, reused.netDocuments, reused.netBytes, fresh.netDocuments, fresh.netBytes)
			}
			for i := range count {
				key := []byte{0, 'k', byte(round), byte(i), 0xff}
				gotReused, okReused, err1 := reused.appendRaw(nil, key)
				gotFresh, okFresh, err2 := fresh.appendRaw(nil, key)
				if err1 != nil || err2 != nil || okReused != okFresh || !bytes.Equal(gotReused, gotFresh) {
					t.Fatalf("round %d key %d mismatch: reused=(%q,%v,%v) fresh=(%q,%v,%v)",
						round, i, gotReused, okReused, err1, gotFresh, okFresh, err2)
				}
			}
			if _, found, err := reused.appendRaw(nil, tmpKey); err != nil || found {
				t.Fatalf("round %d rolled-back key visible: found=%v err=%v", round, found, err)
			}
			reused.release()
			if len(reused.entries) != 0 || len(reused.arena) != 0 || len(reused.probe) != 0 ||
				len(reused.order) != 0 || len(reused.undo) != 0 || reused.netDocuments != 0 || reused.netBytes != 0 {
				t.Fatalf("round %d reused overlay not cleanly reset", round)
			}
		}
		// Oversized buffers must be dropped on release.
		reused.arena = make([]byte, maxNormalBatchRetainedBufferBytes+1)
		reused.probe = make([]byte, maxNormalBatchRetainedBufferBytes+1)
		reused.release()
		if reused.arena != nil || reused.probe != nil {
			t.Fatalf("oversized overlay buffers retained: arena=%d probe=%d", cap(reused.arena), cap(reused.probe))
		}
	})

	t.Run("commandPlanScratchClearsPointersAndRetainsBoundedBytes", func(t *testing.T) {
		var s commandPlanScratch
		s.sessionRead = make([]byte, 512)
		s.authorityRead = make([]byte, 256)
		s.authorityRecord = make([]byte, 256)
		s.slotRead = make([]byte, 512)
		s.decodeRead = make([]byte, 512)
		s.fixedDecode = true
		s.sessionRecord = make([]byte, 512)
		s.slotRecord = make([]byte, 512)
		s.currentValue = make([]byte, 4096)
		s.descriptors = make([]mutationValueDescriptor, 8)
		s.transactionControlRead = make([]byte, 256)
		s.transactionControlRecord = make([]byte, 256)
		s.transactionPayloads[0] = TransactionRelationPayloadView{raw: []byte("payload-0")}
		s.transactionPayloads[1] = TransactionRelationPayloadView{raw: []byte("payload-1")}
		s.transactionPayloadsUsed = 2
		s.transactionRelationRecord[0] = make([]byte, 128, 256)
		s.transactionRelationRecord[1] = make([]byte, 64, maxNormalBatchRetainedBufferBytes+1)
		s.transactionRelationUsed = 2
		s.transactionRows = []transactionRowMutation{
			{key: []byte("k1"), value: []byte("v1")},
			{key: []byte("k2"), value: []byte("v2")},
		}
		s.beforeImages = &beforeImageStaging{}

		s.release()
		if len(s.sessionRead) != 0 || cap(s.sessionRead) != 512 ||
			len(s.transactionControlRead) != 0 || cap(s.transactionControlRead) != 256 ||
			s.fixedDecode ||
			len(s.currentValue) != 0 || cap(s.currentValue) != 4096 ||
			len(s.descriptors) != 0 || cap(s.descriptors) != 8 ||
			len(s.transactionRows) != 0 || s.beforeImages != nil ||
			s.transactionPayloadsUsed != 0 || s.transactionRelationUsed != 0 ||
			s.transactionPayloads[0].raw != nil || s.transactionPayloads[1].raw != nil ||
			len(s.transactionRelationRecord[0]) != 0 || cap(s.transactionRelationRecord[0]) != 256 ||
			s.transactionRelationRecord[1] != nil {
			t.Fatalf("unexpected scratch state after bounded release")
		}
		for i, row := range s.transactionRows[:cap(s.transactionRows)] {
			if row.key != nil || row.value != nil {
				t.Fatalf("transactionRows[%d] retained pointer after release: %+v", i, row)
			}
		}

		// Oversized non-pointer and pointer slices must be dropped to nil.
		s.currentValue = make([]byte, maxNormalBatchRetainedBufferBytes+1)
		s.sessionRead = make([]byte, maxNormalBatchRetainedBufferBytes+1)
		s.transactionControlRead = make([]byte, maxNormalBatchRetainedBufferBytes+1)
		s.descriptors = make([]mutationValueDescriptor, maxNormalBatchRetainedOverlayEntries+1)
		s.transactionRows = make([]transactionRowMutation, maxNormalBatchRetainedOverlayEntries+1)
		s.release()
		if s.currentValue != nil || s.sessionRead != nil || s.transactionControlRead != nil ||
			s.descriptors != nil || s.transactionRows != nil {
			t.Fatalf("oversized scratch buffers retained: current=%d session=%d txRead=%d desc=%d rows=%d",
				cap(s.currentValue), cap(s.sessionRead), cap(s.transactionControlRead), cap(s.descriptors), cap(s.transactionRows))
		}
	})

	t.Run("ApplyNormalBatchMultiWaveParityWithSingleton", func(t *testing.T) {
		batchFix := newNormalBatchFixture(t, 0, 8)
		singleFix := newNormalBatchFixture(t, 0, 8)
		if _, err := batchFix.machine.InstallSnapshot(batchFix.bootstrap); err != nil {
			t.Fatal(err)
		}
		if _, err := singleFix.machine.InstallSnapshot(singleFix.bootstrap); err != nil {
			t.Fatal(err)
		}
		batchSessions := openDistinctBatchSessions(t, batchFix.machine, batchFix.binding, 2, 4)
		singleSessions := openDistinctBatchSessions(t, singleFix.machine, singleFix.binding, 2, 4)
		nextIndex := uint64(2 + len(batchSessions))

		// Run 6 consecutive waves with varying payload sizes, overwrites, and deletes
		// so the pooled normalBatchWorkspace is reused repeatedly across waves.
		for wave := uint64(1); wave <= 6; wave++ {
			entries := make([]raftmodel.NormalApply, len(batchSessions))
			for i := range batchSessions {
				cmd := commandValue(batchFix.binding, wave)
				cmd.ClientID = batchSessions[i].ClientID
				cmd.ClientEpoch = batchSessions[i].ClientEpoch
				key := []byte{0, 'w', byte(i), 0xff}
				if wave == 4 && i%2 == 0 {
					cmd.Batches[0].Mutations = []replication.Mutation{{
						Kind: replication.MutationDelete,
						Key:  key,
					}}
				} else {
					size := 64 + int(wave)*256 + i*31
					if wave == 5 {
						// Shrink payload after larger wave to catch any stale tail byte leaks.
						size = 16
					}
					val := make([]byte, 0, size+16)
					val = append(val, `{"v":"`...)
					val = append(val, bytes.Repeat([]byte{byte('a' + (int(wave)+i)%26)}, size)...)
					val = append(val, `"}`...)
					cmd.Batches[0].Mutations = []replication.Mutation{{
						Kind:  replication.MutationPut,
						Key:   key,
						Value: val,
					}}
				}
				encoded := encodeCommand(t, cmd)
				entries[i] = raftmodel.NormalApply{
					Meta: normalMeta(nextIndex + uint64(i)),
					Data: encoded,
				}
				_ = singleSessions[i]
			}
			witnesses := normalBatchWitnesses(entries)
			applied, batchPub, err := batchFix.machine.ApplyNormalBatch(entries, witnesses)
			if err != nil || applied != len(entries) {
				t.Fatalf("wave %d batch apply = (%d, %v)", wave, applied, err)
			}
			var singlePub raftmodel.Publication
			for _, entry := range entries {
				singlePub, err = singleFix.machine.ApplyNormal(entry.Meta, entry.Data)
				if err != nil {
					t.Fatalf("wave %d single apply idx=%d: %v", wave, entry.Meta.Index, err)
				}
			}
			if batchPub.Applied != singlePub.Applied ||
				batchPub.DataChainDigest != singlePub.DataChainDigest ||
				batchPub.ReplicaSetVersion != singlePub.ReplicaSetVersion {
				t.Fatalf("wave %d parity mismatch: batch=%+v single=%+v", wave, batchPub, singlePub)
			}
			nextIndex += uint64(len(entries))
		}
		batchState := batchFix.machine.state
		singleState := singleFix.machine.state
		if batchState.Applied != singleState.Applied ||
			batchState.DataChainDigest != singleState.DataChainDigest ||
			batchState.LastEntryDigest != singleState.LastEntryDigest ||
			batchState.SessionCount != singleState.SessionCount ||
			batchState.SessionSlotCount != singleState.SessionSlotCount {
			t.Fatalf("final state parity mismatch: batch=%+v single=%+v", batchState, singleState)
		}
		for i := range batchSessions {
			key := []byte{0, 'w', byte(i), 0xff}
			bv, bf, bErr := batchFix.user.Collection.AppendRaw(nil, key)
			sv, sf, sErr := singleFix.user.Collection.AppendRaw(nil, key)
			if bErr != nil || sErr != nil || bf != sf || !bytes.Equal(bv, sv) {
				t.Fatalf("final row %d parity mismatch: batch=(%q,%v,%v) single=(%q,%v,%v)",
					i, bv, bf, bErr, sv, sf, sErr)
			}
		}
	})
}

func BenchmarkApplyNormalBatchScratchRelease(b *testing.B) {
	b.Run("LogicalOverlayResetRelease_32KB", func(b *testing.B) {
		var overlay logicalOverlay
		keys := make([][8]byte, 64)
		val := bytes.Repeat([]byte{'v'}, 512)
		for i := range keys {
			keys[i] = [8]byte{0, 'k', byte(i), byte(i >> 8), 0xff}
		}
		overlay.probe = make([]byte, 32<<10)
		overlay.reset(nil)
		for i := range keys {
			if err := overlay.record(keys[i][:], val, false); err != nil {
				b.Fatal(err)
			}
		}
		_ = overlay.sorted(nil)
		overlay.release()

		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			overlay.reset(nil)
			// Simulate typical batch filling arena (32KB) and probe (32KB).
			overlay.arena = overlay.arena[:32<<10]
			overlay.probe = overlay.probe[:32<<10]
			overlay.entries = overlay.entries[:64]
			overlay.order = overlay.order[:64]
			overlay.release()
		}
	})

	b.Run("CommandPlanScratchRelease_Warm", func(b *testing.B) {
		var s commandPlanScratch
		s.sessionRead = make([]byte, 0, 4096)
		s.authorityRead = make([]byte, 0, 1024)
		s.authorityRecord = make([]byte, 0, 1024)
		s.slotRead = make([]byte, 0, 4096)
		s.decodeRead = make([]byte, 0, 4096)
		s.sessionRecord = make([]byte, 0, 4096)
		s.slotRecord = make([]byte, 0, 4096)
		s.currentValue = make([]byte, 0, 32<<10)
		s.descriptors = make([]mutationValueDescriptor, 0, 64)
		s.transactionControlRecord = make([]byte, 0, 1024)

		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			s.sessionRead = s.sessionRead[:512]
			s.slotRead = s.slotRead[:512]
			s.sessionRecord = s.sessionRecord[:512]
			s.slotRecord = s.slotRecord[:512]
			s.currentValue = s.currentValue[:32<<10]
			s.descriptors = s.descriptors[:64]
			s.begin()
			s.descriptors = s.descriptors[:64]
			s.release()
		}
	})

	b.Run("NormalBatchWorkspaceRelease_Warm", func(b *testing.B) {
		ws := new(normalBatchWorkspace)
		ws.system.arena = make([]byte, 0, 32<<10)
		ws.system.probe = make([]byte, 0, 16<<10)
		ws.system.entries = make([]logicalOverlayEntry, 0, 64)
		ws.system.slots = make([]uint32, 128)
		ws.user.arena = make([]byte, 0, 32<<10)
		ws.user.probe = make([]byte, 0, 32<<10)
		ws.user.entries = make([]logicalOverlayEntry, 0, 64)
		ws.user.slots = make([]uint32, 128)
		ws.attempted.arena = make([]byte, 0, 8<<10)
		ws.attempted.entries = make([]logicalOverlayEntry, 0, 64)
		ws.attempted.slots = make([]uint32, 128)
		ws.plan.currentValue = make([]byte, 0, 32<<10)
		ws.plan.sessionRead = make([]byte, 0, 4096)
		ws.plan.slotRead = make([]byte, 0, 4096)
		ws.plan.sessionRecord = make([]byte, 0, 4096)
		ws.plan.slotRecord = make([]byte, 0, 4096)
		ws.plan.descriptors = make([]mutationValueDescriptor, 0, 64)
		ws.state = make([]byte, 0, 8<<10)
		ws.controlArena = make([]byte, 0, 4<<10)
		ws.completion = make([]byte, 0, 4<<10)
		ws.keys = make([]finalMutation, 0, 64)

		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			ws.system.arena = ws.system.arena[:16<<10]
			ws.system.entries = ws.system.entries[:32]
			ws.user.arena = ws.user.arena[:32<<10]
			ws.user.probe = ws.user.probe[:32<<10]
			ws.user.entries = ws.user.entries[:64]
			ws.attempted.arena = ws.attempted.arena[:4<<10]
			ws.attempted.entries = ws.attempted.entries[:64]
			ws.plan.currentValue = ws.plan.currentValue[:32<<10]
			ws.plan.sessionRead = ws.plan.sessionRead[:512]
			ws.plan.slotRead = ws.plan.slotRead[:512]
			ws.plan.sessionRecord = ws.plan.sessionRecord[:512]
			ws.plan.slotRecord = ws.plan.slotRecord[:512]
			ws.plan.descriptors = ws.plan.descriptors[:64]
			ws.state = ws.state[:2048]
			ws.completion = ws.completion[:1024]
			ws.release()
		}
	})
}
