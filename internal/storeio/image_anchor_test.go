package storeio

import (
	"crypto/sha256"
	"encoding/binary"
	"testing"
)

func TestImageProofRecycle(t *testing.T) {
	for _, mode := range []string{"checkpoint", "split", "unpublished"} {
		t.Run(mode, func(t *testing.T) {
			r, path := createTestJournal(t, 64<<10)
			write := func() {
				if _, err := r.AppendBatch(r.LiveEndGeneration()+1, []RecoveryBatchEntry{{Kind: RecoveryRecordKindPut, Key: []byte("k"), Value: []byte("v")}}); err != nil {
					t.Fatal(err)
				}
				if err := r.Sync(false); err != nil {
					t.Fatal(err)
				}
			}
			write()
			p := r.Position()
			raw := make([]byte, p.Offset)
			if _, err := r.file.ReadAt(raw, recoveryJournalRegionStart); err != nil {
				t.Fatal(err)
			}
			sum := sha256.Sum256(raw)
			var s ImageSplit
			defer s.Close()
			s.Acknowledge(p)
			s.Anchor(p, sum)
			if mode == "unpublished" {
				write()
			}
			end := r.LiveEndGeneration()
			if mode == "checkpoint" {
				s.CaptureCheckpoint(r, end)
			} else {
				s.Capture(r, end)
				end++
			}
			if err := r.Recycle(end, false); err != nil {
				t.Fatal(err)
			}
			s.Confirm(r, end)
			base := r.Position()
			write()
			if err := r.Close(); err != nil {
				t.Fatal(err)
			}
			r = reopenTestJournal(t, path)
			defer r.Close()
			h := r.Position().Header
			got, ok := p.AfterRecycle(h, sum)
			if mode == "unpublished" {
				if ok || h.ImageProof != ([32]byte{}) {
					t.Fatal("unpublished append certified")
				}
				return
			}
			if !ok || got != base {
				t.Fatal("lost proof", got, base)
			}
			sum[0] ^= 1
			if _, ok = p.AfterRecycle(h, sum); ok {
				t.Fatal("different history accepted")
			}
			if err := r.Recycle(r.LiveEndGeneration(), false); err != nil {
				t.Fatal(err)
			}
			if r.Position().Header.ImageProof != ([32]byte{}) {
				t.Fatal("stale proof retained")
			}
		})
	}
}

func TestImageProofHeaderValidation(t *testing.T) {
	h := testJournalHeader(t, 64<<10)
	h.RecycleCount = 2
	h.ImageProof[0] = 1
	var raw [RecoveryJournalHeaderSize]byte
	for _, mode := range []string{"missing-flag", "empty-proof", "reserved"} {
		if _, err := EncodeRecoveryJournalHeader(raw[:], h); err != nil {
			t.Fatal(err)
		}
		switch mode {
		case "missing-flag":
			raw[88] &^= byte(recoveryJournalFlagImageProof)
		case "empty-proof":
			raw[108] = 0
		case "reserved":
			raw[140] = 1
		}
		sum := PageChecksum(raw[:504])
		binary.LittleEndian.PutUint32(raw[504:], sum)
		binary.LittleEndian.PutUint32(raw[508:], ^sum)
		if _, err := DecodeRecoveryJournalHeader(raw[:]); err == nil {
			t.Fatal(mode)
		}
	}
}
