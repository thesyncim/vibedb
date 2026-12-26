package durable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/internal/pageio"
	"github.com/thesyncim/vibedb/internal/storeio"
)

func TestSpliceCanonicalJSONIntField(t *testing.T) {
	cases := []struct {
		name      string
		doc       string
		fieldKey  string
		op        FieldDeltaOp
		operand   int64
		want      string
		unchanged bool
		spliced   bool
	}{
		{
			name:     "add_last_field",
			doc:      `{"body":"hello \"world\": {\"val\":999}","grp":2,"id":1,"val":37}`,
			fieldKey: `"val":`,
			op:       FieldDeltaAddInt64,
			operand:  1,
			want:     `{"body":"hello \"world\": {\"val\":999}","grp":2,"id":1,"val":38}`,
			spliced:  true,
		},
		{
			name:     "add_middle_field_negative",
			doc:      `{"a":1,"val":-10,"z":"ok"}`,
			fieldKey: `"val":`,
			op:       FieldDeltaAddInt64,
			operand:  25,
			want:     `{"a":1,"val":15,"z":"ok"}`,
			spliced:  true,
		},
		{
			name:     "set_field",
			doc:      `{"nested":{"val":12},"val":5}`,
			fieldKey: `"val":`,
			op:       FieldDeltaSetInt64,
			operand:  -42,
			want:     `{"nested":{"val":12},"val":-42}`,
			spliced:  true,
		},
		{
			name:      "set_unchanged",
			doc:       `{"id":1,"val":7}`,
			fieldKey:  `"val":`,
			op:        FieldDeltaSetInt64,
			operand:   7,
			unchanged: true,
			spliced:   true,
		},
		{
			name:     "add_overflow_declines",
			doc:      `{"id":1,"val":9223372036854775807}`,
			fieldKey: `"val":`,
			op:       FieldDeltaAddInt64,
			operand:  1,
			spliced:  false,
		},
		{
			name:     "add_underflow_declines",
			doc:      `{"id":1,"val":-9223372036854775808}`,
			fieldKey: `"val":`,
			op:       FieldDeltaAddInt64,
			operand:  -1,
			spliced:  false,
		},
		{
			name:     "float_declines",
			doc:      `{"id":1,"val":3.5}`,
			fieldKey: `"val":`,
			op:       FieldDeltaAddInt64,
			operand:  1,
			spliced:  false,
		},
		{
			name:     "null_declines",
			doc:      `{"id":1,"val":null}`,
			fieldKey: `"val":`,
			op:       FieldDeltaAddInt64,
			operand:  1,
			spliced:  false,
		},
		{
			name:     "string_declines",
			doc:      `{"id":1,"val":"12"}`,
			fieldKey: `"val":`,
			op:       FieldDeltaAddInt64,
			operand:  1,
			spliced:  false,
		},
		{
			name:     "leading_zero_declines",
			doc:      `{"id":1,"val":01}`,
			fieldKey: `"val":`,
			op:       FieldDeltaAddInt64,
			operand:  1,
			spliced:  false,
		},
	}

	var buf [256]byte
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, _, unch, ok := spliceCanonicalJSONIntField(buf[:0], []byte(tc.doc), []byte(tc.fieldKey), tc.op, tc.operand)
			if ok != tc.spliced || unch != tc.unchanged {
				t.Fatalf("got (ok=%v unch=%v %q), want (ok=%v unch=%v %q)", ok, unch, got, tc.spliced, tc.unchanged, tc.want)
			}
			if ok && !unch && string(got) != tc.want {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
		})
	}

	// Verify 0 allocations warm.
	doc := []byte(`{"body":"distributed consensus raft","grp":2,"id":1,"val":37}`)
	fk := []byte(`"val":`)
	allocs := alloctest.PerRun(100, func() {
		out, _, _, ok := spliceCanonicalJSONIntField(buf[:0], doc, fk, FieldDeltaAddInt64, 1)
		if !ok || len(out) == 0 {
			t.Fatal("splice failed")
		}
	})
	if allocs != 0 {
		t.Fatalf("spliceCanonicalJSONIntField warm allocs = %.2f, want 0", allocs)
	}
}

func TestUpdateJSONIntFieldDirectDurabilityAndZeroAllocs(t *testing.T) {
	for _, mode := range []pageio.WALSyncMethod{pageio.WALSyncFsync, pageio.WALSyncFsyncWritethrough} {
		t.Run(mode.String(), func(t *testing.T) {
			prev := pageio.DefaultWALSyncMethod()
			if err := pageio.SetDefaultWALSyncMethod(mode); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = pageio.SetDefaultWALSyncMethod(prev) })

			path := filepath.Join(t.TempDir(), "field_delta.db")
			f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
			if err != nil {
				t.Fatal(err)
			}
			opts := Options{
				Durability:      DurabilitySync,
				RecoveryJournal: true,
			}
			tbl, err := Create(f, opts)
			if err != nil {
				_ = f.Close()
				t.Fatal(err)
			}

			var keyBuf [32]byte
			key1 := orderedkey.AppendInt64Ascending(keyBuf[:0], 1)
			doc1 := []byte(`{"body":"alpha","id":1,"val":10}`)
			if _, err := tbl.Put(key1, doc1); err != nil {
				_ = tbl.Close()
				t.Fatal(err)
			}

			// Add 5 -> 15.
			handled, updated, err := tbl.UpdateJSONIntFieldDirect(key1, []byte(`"val":`), FieldDeltaAddInt64, 5)
			if err != nil || !handled || !updated {
				t.Logf("diag: syncJrn=%v jrn=%v overlay=%v pendingParents=%d packedPending=%v opaque=%v",
					tbl.syncJournalLane(), tbl.journal != nil, tbl.overlay() != nil,
					len(tbl.primaryPendingParents), tbl.packedLogicalCutPending(), tbl.options.OpaqueValues)
				_ = tbl.Close()
				t.Fatalf("add: handled=%v updated=%v err=%v", handled, updated, err)
			}
			// Set 99.
			handled, updated, err = tbl.UpdateJSONIntFieldDirect(key1, []byte(`"val":`), FieldDeltaSetInt64, 99)
			if err != nil || !handled || !updated {
				_ = tbl.Close()
				t.Fatalf("set: handled=%v updated=%v err=%v", handled, updated, err)
			}
			// Missing key -> handled=true, updated=false.
			var missBuf [32]byte
			missKey := orderedkey.AppendInt64Ascending(missBuf[:0], 999)
			handled, updated, err = tbl.UpdateJSONIntFieldDirect(missKey, []byte(`"val":`), FieldDeltaAddInt64, 1)
			if err != nil || !handled || updated {
				_ = tbl.Close()
				t.Fatalf("miss: handled=%v updated=%v err=%v", handled, updated, err)
			}
			// Overflow -> handled=false (caller falls back to SQL error 22003).
			handled, _, err = tbl.UpdateJSONIntFieldDirect(key1, []byte(`"val":`), FieldDeltaSetInt64, math.MaxInt64)
			if err != nil || !handled {
				_ = tbl.Close()
				t.Fatalf("set max: handled=%v err=%v", handled, err)
			}
			handled, _, err = tbl.UpdateJSONIntFieldDirect(key1, []byte(`"val":`), FieldDeltaAddInt64, 1)
			if err != nil || handled {
				_ = tbl.Close()
				t.Fatalf("overflow: handled=%v err=%v, want handled=false", handled, err)
			}

			// Reset to 100 and prove 0 allocs/run warm.
			if _, _, err := tbl.UpdateJSONIntFieldDirect(key1, []byte(`"val":`), FieldDeltaSetInt64, 100); err != nil {
				_ = tbl.Close()
				t.Fatal(err)
			}
			allocs := alloctest.PerRun(20, func() {
				h, u, uerr := tbl.UpdateJSONIntFieldDirect(key1, []byte(`"val":`), FieldDeltaAddInt64, 1)
				if uerr != nil || !h || !u {
					t.Fatalf("warm update: h=%v u=%v err=%v", h, u, uerr)
				}
			})
			if allocs != 0 {
				_ = tbl.Close()
				t.Fatalf("UpdateJSONIntFieldDirect warm allocs = %.2f, want 0", allocs)
			}

			// Reopen and verify durable value == 120 (or 120+warmup -> read current before close).
			wantRaw, found, err := tbl.AppendRaw(nil, key1)
			if err != nil || !found {
				_ = tbl.Close()
				t.Fatalf("AppendRaw before close: found=%v err=%v", found, err)
			}
			if err := tbl.Close(); err != nil {
				t.Fatal(err)
			}

			f2, err := os.OpenFile(path, os.O_RDWR, 0o600)
			if err != nil {
				t.Fatal(err)
			}
			reopened, err := Open(f2, opts)
			if err != nil {
				_ = f2.Close()
				t.Fatal(err)
			}
			defer reopened.Close()
			gotRaw, found, err := reopened.AppendRaw(nil, key1)
			if err != nil || !found {
				t.Fatalf("AppendRaw after reopen: found=%v err=%v", found, err)
			}
			if !bytes.Equal(gotRaw, wantRaw) {
				t.Fatalf("after reopen got %s, want %s", gotRaw, wantRaw)
			}
		})
	}
}

func TestCompactFieldDeltaWALBytesAndCorruption(t *testing.T) {
	// 1. Round-trip + fail-closed codec validation.
	cases := []struct {
		op      uint8
		operand int64
		fk      string
	}{
		{storeio.RecoveryFieldDeltaOpAddInt64, 1, `"val":`},
		{storeio.RecoveryFieldDeltaOpAddInt64, -1, `"val":`},
		{storeio.RecoveryFieldDeltaOpSetInt64, 0, `"counter":`},
		{storeio.RecoveryFieldDeltaOpSetInt64, 123456789, `"val":`},
		{storeio.RecoveryFieldDeltaOpSetInt64, math.MaxInt64, `"x":`},
		{storeio.RecoveryFieldDeltaOpSetInt64, math.MinInt64, `"x":`},
	}
	var buf [128]byte
	for _, tc := range cases {
		raw, err := storeio.AppendRecoveryFieldDeltaValue(buf[:0], tc.op, tc.operand, []byte(tc.fk))
		if err != nil {
			t.Fatalf("append %+v: %v", tc, err)
		}
		gotOp, gotOperand, gotFK, ok := storeio.DecodeRecoveryFieldDeltaValue(raw)
		if !ok || gotOp != tc.op || gotOperand != tc.operand || string(gotFK) != tc.fk {
			t.Fatalf("decode %+v: got op=%d operand=%d fk=%q ok=%v", tc, gotOp, gotOperand, gotFK, ok)
		}
		// Truncated payload must fail closed.
		if _, _, _, ok := storeio.DecodeRecoveryFieldDeltaValue(raw[:len(raw)-1]); ok {
			t.Fatalf("truncated payload accepted for %+v", tc)
		}
		// Trailing byte must fail closed.
		withExtra := append(append([]byte(nil), raw...), 0)
		if _, _, _, ok := storeio.DecodeRecoveryFieldDeltaValue(withExtra); ok {
			t.Fatalf("trailing byte accepted for %+v", tc)
		}
	}
	// Invalid op and bad fieldKey tokens must fail closed.
	if _, err := storeio.AppendRecoveryFieldDeltaValue(buf[:0], 2, 1, []byte(`"val":`)); !errors.Is(err, storeio.ErrInvalidWrite) {
		t.Fatalf("invalid op err=%v, want ErrInvalidWrite", err)
	}
	for _, bad := range [][]byte{
		{storeio.RecoveryFieldDeltaOpSetInt64, 0, 5, 'v', 'a', 'l', '"', ':'},       // missing opening quote
		{storeio.RecoveryFieldDeltaOpSetInt64, 0, 5, '"', 'v', 'a', 'l', '"'},       // missing colon
		{storeio.RecoveryFieldDeltaOpSetInt64, 0, 2, '"', ':'},                      // too short
		{2, 0, 6, '"', 'v', 'a', 'l', '"', ':'},                                     // unknown op
		{storeio.RecoveryFieldDeltaOpSetInt64, 0x80, 0x80, 0x80},                    // truncated varint
		{storeio.RecoveryFieldDeltaOpSetInt64},                                      // empty
		{storeio.RecoveryFieldDeltaOpSetInt64, 0, 99, '"', 'v', 'a', 'l', '"', ':'}, // len mismatch
	} {
		if _, _, _, ok := storeio.DecodeRecoveryFieldDeltaValue(bad); ok {
			t.Fatalf("bad payload %x unexpectedly decoded", bad)
		}
	}

	// 2. Compare 16-update batch wire size: full JSON Put vs compact binary FieldDelta.
	const n = 16
	keys := make([][]byte, n)
	jsonVals := make([][]byte, n)
	deltaVals := make([][]byte, n)
	jsonEntries := make([]storeio.RecoveryBatchEntry, n)
	deltaEntries := make([]storeio.RecoveryBatchEntry, n)
	var jsonRawBytes, deltaRawBytes int
	for i := range n {
		keys[i] = orderedkey.AppendInt64Ascending(nil, int64(i+1))
		// Mix per-row high-entropy text so VJW1 cannot collapse 16 full JSON rows
		// into a single 512-byte sector (mirroring real workload records).
		var tag [24]byte
		h := uint64(i+1) * 0x9e3779b97f4a7c15
		for j := range tag {
			h ^= h << 13
			h ^= h >> 7
			h ^= h << 17
			tag[j] = 'a' + byte(h%26)
		}
		jsonVals[i] = []byte(fmt.Sprintf(`{"body":"%s","grp":%d,"id":%d,"val":%d}`, tag, (i*17)%50, i+1, 1000+i))
		dv, err := storeio.AppendRecoveryFieldDeltaValue(nil, storeio.RecoveryFieldDeltaOpSetInt64, int64(1000+i), []byte(`"val":`))
		if err != nil {
			t.Fatal(err)
		}
		deltaVals[i] = dv
		jsonRawBytes += len(jsonVals[i])
		deltaRawBytes += len(dv)
		jsonEntries[i] = storeio.RecoveryBatchEntry{Kind: storeio.RecoveryRecordKindPut, Key: keys[i], Value: jsonVals[i]}
		deltaEntries[i] = storeio.RecoveryBatchEntry{Kind: storeio.RecoveryRecordKindFieldDelta, Key: keys[i], Value: deltaVals[i]}
	}
	jsonDir := t.TempDir()
	deltaDir := t.TempDir()
	makeJ := func(dir string) *storeio.RecoveryJournal {
		p := filepath.Join(dir, "wal.vjrn")
		jf, err := os.OpenFile(p, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		j, err := storeio.CreateRecoveryJournal(jf, storeio.RecoveryJournalHeader{
			StoreID:        [16]byte{1},
			JournalID:      [16]byte{2},
			PageSize:       4096,
			SectorSize:     storeio.RecoveryJournalMinSectorSize,
			BaseGeneration: 1,
			Capacity:       64 << 10,
		})
		if err != nil {
			_ = jf.Close()
			t.Fatal(err)
		}
		return j
	}
	jJSON := makeJ(jsonDir)
	if _, err := jJSON.AppendBatch(2, jsonEntries); err != nil {
		_ = jJSON.Close()
		t.Fatal(err)
	}
	jsonBytes := jJSON.Cursor()
	_ = jJSON.Close()

	jDelta := makeJ(deltaDir)
	if _, err := jDelta.AppendBatch(2, deltaEntries); err != nil {
		_ = jDelta.Close()
		t.Fatal(err)
	}
	deltaBytes := jDelta.Cursor()
	_ = jDelta.Close()

	t.Logf("16-update batch WAL bytes: JSON=%d (%.1f B/op, raw %d B), FieldDelta=%d (%.1f B/op, raw %d B), disk_ratio=%.2fx raw_ratio=%.2fx",
		jsonBytes, float64(jsonBytes)/n, jsonRawBytes, deltaBytes, float64(deltaBytes)/n, deltaRawBytes,
		float64(jsonBytes)/float64(deltaBytes), float64(jsonRawBytes)/float64(deltaRawBytes))
	if deltaBytes != storeio.RecoveryJournalMinSectorSize {
		t.Fatalf("expected 16-update compact FieldDelta batch to fit in 1 sector (%d B), got %d B",
			storeio.RecoveryJournalMinSectorSize, deltaBytes)
	}
	if deltaBytes >= jsonBytes {
		t.Fatalf("compact FieldDelta (%d B) must be strictly smaller than JSON (%d B)", deltaBytes, jsonBytes)
	}

	// 3. Checksum-valid standalone FieldDelta with corrupted payload must fail closed with ErrRecoveryJournalRecord.
	badRec := make([]byte, storeio.RecoveryJournalMinSectorSize)
	badPayload := []byte{storeio.RecoveryFieldDeltaOpSetInt64, 0, 5, 'x', 'a', 'l', '"', ':'} // missing leading quote
	binary.LittleEndian.PutUint32(badRec[0:4], 0x44455256)                                    // "VRED"
	binary.LittleEndian.PutUint16(badRec[4:6], storeio.RecoveryRecordKindFieldDelta)
	binary.LittleEndian.PutUint64(badRec[8:16], 1)
	binary.LittleEndian.PutUint64(badRec[16:24], 2)
	binary.LittleEndian.PutUint32(badRec[24:28], uint32(len(keys[0])))
	binary.LittleEndian.PutUint32(badRec[28:32], uint32(len(badPayload)))
	cur := storeio.RecoveryJournalRecordPrefixSize
	cur += copy(badRec[cur:], keys[0])
	cur += copy(badRec[cur:], badPayload)
	csum := storeio.PageChecksum(badRec[:cur])
	binary.LittleEndian.PutUint32(badRec[cur:cur+4], csum)
	binary.LittleEndian.PutUint32(badRec[cur+4:cur+8], ^csum)
	if _, _, err := storeio.DecodeRecoveryRecord(badRec, storeio.RecoveryJournalMinSectorSize, 1); !errors.Is(err, storeio.ErrRecoveryJournalRecord) {
		t.Fatalf("corrupt checksum-valid FieldDelta err=%v, want ErrRecoveryJournalRecord", err)
	}

	// 4. End-to-end table replay of uncheckpointed standalone + batch FieldDelta records.
	prev := pageio.DefaultWALSyncMethod()
	if err := pageio.SetDefaultWALSyncMethod(pageio.WALSyncFsync); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pageio.SetDefaultWALSyncMethod(prev) })

	dbPath := filepath.Join(t.TempDir(), "replay_fd.db")
	f, err := os.OpenFile(dbPath, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	opts := Options{Durability: DurabilitySync, RecoveryJournal: true}
	tbl, err := Create(f, opts)
	if err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	for i := range n {
		doc := []byte(fmt.Sprintf(`{"body":"payload %d","id":%d,"val":%d}`, i+1, i+1, i*10))
		if _, err := tbl.Put(keys[i], doc); err != nil {
			_ = tbl.Close()
			t.Fatal(err)
		}
	}
	// Issue standalone AddInt64 and batch SetInt64 updates without explicit Flush, then simulate reopen.
	if h, u, err := tbl.UpdateJSONIntFieldDirect(keys[0], []byte(`"val":`), FieldDeltaAddInt64, 7); err != nil || !h || !u {
		_ = tbl.Close()
		t.Fatalf("standalone delta: h=%v u=%v err=%v", h, u, err)
	}
	batchOps := make([]FieldDeltaBatchOp, n)
	for i := range n {
		batchOps[i] = FieldDeltaBatchOp{
			Key:      keys[i],
			FieldKey: []byte(`"val":`),
			Op:       FieldDeltaAddInt64,
			Operand:  3,
		}
	}
	if err := tbl.UpdateJSONIntFieldDirectBatch(batchOps); err != nil {
		_ = tbl.Close()
		t.Fatal(err)
	}
	// Re-open from disk and verify every single row reconstructed accurately.
	if err := tbl.Close(); err != nil {
		t.Fatal(err)
	}
	f2, err := os.OpenFile(dbPath, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(f2, opts)
	if err != nil {
		_ = f2.Close()
		t.Fatal(err)
	}
	defer reopened.Close()
	for i := range n {
		wantVal := i*10 + 3
		if i == 0 {
			wantVal += 7
		}
		want := []byte(fmt.Sprintf(`{"body":"payload %d","id":%d,"val":%d}`, i+1, i+1, wantVal))
		got, found, err := reopened.AppendRaw(nil, keys[i])
		if err != nil || !found || !bytes.Equal(got, want) {
			t.Fatalf("row %d: found=%v err=%v got=%s want=%s", i+1, found, err, got, want)
		}
	}
}

func TestUpdateJSONIntFieldDirectBatch(t *testing.T) {
	prev := pageio.DefaultWALSyncMethod()
	if err := pageio.SetDefaultWALSyncMethod(pageio.WALSyncFsync); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pageio.SetDefaultWALSyncMethod(prev) })

	path := filepath.Join(t.TempDir(), "batch_fd.db")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	opts := Options{Durability: DurabilitySync, RecoveryJournal: true}
	tbl, err := Create(f, opts)
	if err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	defer tbl.Close()

	const rows = 8
	keys := make([][]byte, rows)
	for i := range rows {
		keys[i] = orderedkey.AppendInt64Ascending(nil, int64(i+1))
		doc := []byte(fmt.Sprintf(`{"body":"row %d","id":%d,"val":%d}`, i+1, i+1, i*10))
		if _, err := tbl.Put(keys[i], doc); err != nil {
			t.Fatal(err)
		}
	}
	// Overflow row (row 8).
	if h, _, err := tbl.UpdateJSONIntFieldDirect(keys[7], []byte(`"val":`), FieldDeltaSetInt64, math.MaxInt64); err != nil || !h {
		t.Fatalf("set max: h=%v err=%v", h, err)
	}
	missKey := orderedkey.AppendInt64Ascending(nil, 9999)
	ops := []FieldDeltaBatchOp{
		{Key: keys[0], FieldKey: []byte(`"val":`), Op: FieldDeltaAddInt64, Operand: 5},
		{Key: keys[0], FieldKey: []byte(`"val":`), Op: FieldDeltaAddInt64, Operand: 7}, // same-key FIFO fold -> +12
		{Key: keys[1], FieldKey: []byte(`"val":`), Op: FieldDeltaSetInt64, Operand: 42},
		{Key: missKey, FieldKey: []byte(`"val":`), Op: FieldDeltaAddInt64, Operand: 1}, // missing -> handled=true, updated=false
		{Key: keys[7], FieldKey: []byte(`"val":`), Op: FieldDeltaAddInt64, Operand: 1}, // overflow -> handled=false
	}
	before := tbl.Stats()
	if err := tbl.UpdateJSONIntFieldDirectBatch(ops); err != nil {
		t.Fatal(err)
	}
	after := tbl.Stats()
	if syncs := after.JournalStrictSyncs - before.JournalStrictSyncs; syncs != 1 {
		t.Fatalf("batch syncs = %d, want 1", syncs)
	}
	if !ops[0].Handled || !ops[0].Updated || !ops[1].Handled || !ops[1].Updated {
		t.Fatalf("same-key ops not handled/updated: %+v %+v", ops[0], ops[1])
	}
	if !ops[2].Handled || !ops[2].Updated {
		t.Fatalf("set op not handled/updated: %+v", ops[2])
	}
	if !ops[3].Handled || ops[3].Updated {
		t.Fatalf("missing key op want handled=true updated=false, got %+v", ops[3])
	}
	if ops[4].Handled || ops[4].Updated {
		t.Fatalf("overflow op want handled=false updated=false, got %+v", ops[4])
	}
	got0, _, _ := tbl.AppendRaw(nil, keys[0])
	if want := `{"body":"row 1","id":1,"val":12}`; string(got0) != want {
		t.Fatalf("row 1 got %s, want %s", got0, want)
	}
	got1, _, _ := tbl.AppendRaw(nil, keys[1])
	if want := `{"body":"row 2","id":2,"val":42}`; string(got1) != want {
		t.Fatalf("row 2 got %s, want %s", got1, want)
	}
}

func TestWALRingConcurrentStressNoLostWakeup(t *testing.T) {
	prev := pageio.DefaultWALSyncMethod()
	if err := pageio.SetDefaultWALSyncMethod(pageio.WALSyncFsync); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pageio.SetDefaultWALSyncMethod(prev) })

	path := filepath.Join(t.TempDir(), "walring_stress.db")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	tbl, err := Create(f, Options{Durability: DurabilitySync, RecoveryJournal: true})
	if err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	defer tbl.Close()

	const workers = 32
	const perWorker = 16
	var wg sync.WaitGroup
	errCh := make(chan error, workers*perWorker)
	for w := range workers {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			var kbuf [32]byte
			for j := range perWorker {
				id := int64(worker*perWorker + j + 1)
				k := orderedkey.AppendInt64Ascending(kbuf[:0], id)
				doc := []byte(fmt.Sprintf(`{"id":%d,"val":%d}`, id, id*2))
				pub, perr := tbl.SubmitTypedInsert(k, doc, nil, tbl.Generation())
				if perr != nil || !pub {
					errCh <- fmt.Errorf("id=%d pub=%v err=%v", id, pub, perr)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
	for id := int64(1); id <= workers*perWorker; id++ {
		k := orderedkey.AppendInt64Ascending(nil, id)
		got, found, err := tbl.AppendRaw(nil, k)
		want := fmt.Sprintf(`{"id":%d,"val":%d}`, id, id*2)
		if err != nil || !found || string(got) != want {
			t.Fatalf("id=%d: found=%v err=%v got=%s want=%s", id, found, err, got, want)
		}
	}
}

func TestUpdateJSONIntFieldDirectBatchCrossConnCoalescingAndZeroAllocs(t *testing.T) {
	prev := pageio.DefaultWALSyncMethod()
	if err := pageio.SetDefaultWALSyncMethod(pageio.WALSyncFsync); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pageio.SetDefaultWALSyncMethod(prev) })

	path := filepath.Join(t.TempDir(), "fd_batch_coal.db")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	tbl, err := Create(f, Options{Durability: DurabilitySync, RecoveryJournal: true})
	if err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	defer tbl.Close()

	const numRows = 64
	keys := make([][]byte, numRows)
	for i := range numRows {
		id := int64(i + 1)
		keys[i] = orderedkey.AppendInt64Ascending(nil, id)
		doc := []byte(fmt.Sprintf(`{"id":%d,"val":%d}`, id, 0))
		if _, err := tbl.Put(keys[i], doc); err != nil {
			t.Fatal(err)
		}
	}

	fk := []byte(`"val":`)
	// Verify 0.00 allocs/run warm for uncontended UpdateJSONIntFieldDirectBatch (K=8).
	warmOps := make([]FieldDeltaBatchOp, 8)
	for i := range warmOps {
		warmOps[i] = FieldDeltaBatchOp{
			Key:      keys[i],
			FieldKey: fk,
			Op:       FieldDeltaAddInt64,
			Operand:  1,
		}
	}
	// Warm once so combiner & scratch buffers are initialized.
	if err := tbl.UpdateJSONIntFieldDirectBatch(warmOps); err != nil {
		t.Fatal(err)
	}
	warmRuns := int64(1)
	allocs := alloctest.PerRun(50, func() {
		warmRuns++
		if err := tbl.UpdateJSONIntFieldDirectBatch(warmOps); err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("UpdateJSONIntFieldDirectBatch(K=8) warm allocs = %.2f, want 0", allocs)
	}

	// Verify 16 concurrent goroutines x K=16 pipelined ops coalesce in fieldDeltaCombiner
	// with exact per-key FIFO semantics and strictly fewer syncs than independent batches.
	const workers = 16
	const batchK = 16
	const waves = 8
	before := tbl.Stats()
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := range workers {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			ops := make([]FieldDeltaBatchOp, batchK)
			for wave := range waves {
				for j := range batchK {
					row := (w*batchK + j + wave) % numRows
					ops[j] = FieldDeltaBatchOp{
						Key:      keys[row],
						FieldKey: fk,
						Op:       FieldDeltaAddInt64,
						Operand:  1,
					}
				}
				if err := tbl.UpdateJSONIntFieldDirectBatch(ops); err != nil {
					errCh <- err
					return
				}
				for j := range batchK {
					if !ops[j].Handled || !ops[j].Updated || ops[j].Err != nil {
						errCh <- fmt.Errorf("w=%d wave=%d j=%d: %+v", w, wave, j, ops[j])
						return
					}
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
	after := tbl.Stats()
	syncs := after.JournalStrictSyncs - before.JournalStrictSyncs
	t.Logf("16x16x%d updates (%d ops) committed in %d journal syncs (avg %.1f ops/sync)",
		waves, workers*batchK*waves, syncs, float64(workers*batchK*waves)/float64(max(syncs, 1)))
	if syncs >= workers*waves {
		t.Fatalf("expected cross-connection coalescing (< %d syncs), got %d", workers*waves, syncs)
	}
	var expected [numRows]int64
	for i := range 8 {
		expected[i] = warmRuns
	}
	for w := range workers {
		for wave := range waves {
			for j := range batchK {
				expected[(w*batchK+j+wave)%numRows]++
			}
		}
	}
	for i := range numRows {
		raw, found, err := tbl.AppendRaw(nil, keys[i])
		if err != nil || !found {
			t.Fatalf("row %d: found=%v err=%v", i+1, found, err)
		}
		exp := fmt.Sprintf(`{"id":%d,"val":%d}`, i+1, expected[i])
		if string(raw) != exp {
			t.Fatalf("row %d: got %s, want %s", i+1, raw, exp)
		}
	}
}

func TestFieldDeltaReachesVRS1(t *testing.T) {
	prev := pageio.DefaultWALSyncMethod()
	if err := pageio.SetDefaultWALSyncMethod(pageio.WALSyncFsync); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pageio.SetDefaultWALSyncMethod(prev) })

	schema, err := CompileTypedTupleSchema([]TypedColumnSpec{
		{Name: "id", Kind: TypedColInt64},
		{Name: "grp", Kind: TypedColInt64},
		{Name: "val", Kind: TypedColInt64},
		{Name: "body", Kind: TypedColText},
	})
	if err != nil {
		t.Fatal(err)
	}

	path := filepath.Join(t.TempDir(), "field_delta_vrs1.db")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	tbl, err := Create(f, Options{Durability: DurabilitySync, RecoveryJournal: true})
	if err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	defer tbl.Close()

	const nRows = 128
	keys := make([][]byte, nRows)
	for i := range nRows {
		id := int64(i + 1)
		keys[i] = orderedkey.AppendInt64Ascending(nil, id)
		doc := []byte(fmt.Sprintf(`{"body":"doc-%d","grp":%d,"id":%d,"val":%d}`, id, id%8, id, id*10))
		if _, err := tbl.Put(keys[i], doc); err != nil {
			t.Fatal(err)
		}
	}
	if err := tbl.Flush(); err != nil {
		t.Fatal(err)
	}
	snap, err := tbl.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	idx, err := BuildTableVRS1FromSnapshot(snap, schema, 0)
	_ = snap.Close()
	if err != nil {
		t.Fatal(err)
	}
	tbl.AttachVRS1(idx)

	// check compares the columns' value of row id with want; ok is false for a
	// row that must be gone.
	check := func(id, want int64, ok bool) {
		t.Helper()
		have, delta, live := tbl.AttachedVRS1LiveWithDelta()
		if !live || have != idx {
			t.Fatal("the columns stopped following the table")
		}
		got, found := int64(0), !delta.BaseDead(int(id-1))
		if found {
			if got, _, err = idx.ReadRowInt64(2, int(id-1)); err != nil {
				t.Fatal(err)
			}
		} else if r := deltaRowOf(delta, id); r >= 0 {
			got, found = delta.Ints[2][r], true
		}
		if found != ok || got != want {
			t.Fatalf("row %d = (%d, %v), want (%d, %v)", id, got, found, want, ok)
		}
	}
	h, u, err := tbl.UpdateJSONIntFieldDirect(keys[4], []byte(`"val":`), FieldDeltaSetInt64, 55555)
	if err != nil || !h || !u {
		t.Fatalf("direct delta: h=%v u=%v err=%v", h, u, err)
	}
	check(5, 55555, true)

	if err := tbl.UpdateJSONIntFieldDirectBatch([]FieldDeltaBatchOp{
		{Key: keys[9], FieldKey: []byte(`"val":`), Op: FieldDeltaAddInt64, Operand: 7},
		{Key: keys[9], FieldKey: []byte(`"val":`), Op: FieldDeltaAddInt64, Operand: 3},
		{Key: keys[19], FieldKey: []byte(`"val":`), Op: FieldDeltaSetInt64, Operand: 99999},
	}); err != nil {
		t.Fatal(err)
	}
	check(10, 110, true)
	check(20, 99999, true)
	check(1, 10, true)

	if _, err := tbl.Put(keys[29], []byte(`{"body":"replaced","grp":1,"id":30,"val":777}`)); err != nil {
		t.Fatal(err)
	}
	check(30, 777, true)
	check(5, 55555, true)
	if deleted, err := tbl.Delete(keys[39]); err != nil || !deleted {
		t.Fatalf("Delete(row 40): deleted=%v err=%v", deleted, err)
	}
	check(40, 0, false)
}

func TestUpdateJSONIntFieldDirectBatchRetriesAfterJournalRoom(t *testing.T) {
	prev := pageio.DefaultWALSyncMethod()
	if err := pageio.SetDefaultWALSyncMethod(pageio.WALSyncFsync); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pageio.SetDefaultWALSyncMethod(prev) })

	path := filepath.Join(t.TempDir(), "fd_batch_retry.db")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	tbl, err := Create(f, Options{Durability: DurabilitySync, RecoveryJournal: true})
	if err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	defer tbl.Close()

	const numRows = 32
	keys := make([][]byte, numRows)
	for i := range numRows {
		id := int64(i + 1)
		keys[i] = orderedkey.AppendInt64Ascending(nil, id)
		doc := []byte(fmt.Sprintf(`{"id":%d,"val":0}`, id))
		if _, err := tbl.Put(keys[i], doc); err != nil {
			t.Fatal(err)
		}
	}

	// Fill the journal close to its current capacity (with a small bounded
	// iteration cap) so the next UpdateJSONIntFieldDirectBatch wave actually
	// triggers ensurePrimaryBatchJournalRoom() and exercises the retry path.
	if tbl.journal != nil {
		padKey := orderedkey.AppendInt64Ascending(nil, 9999)
		padVal := make([]byte, 0, 16<<10)
		padVal = append(padVal, `{"p":"`...)
		for len(padVal) < (16<<10)-2 {
			padVal = append(padVal, 'x')
		}
		padVal = append(padVal, `"}`...)
		for range 128 {
			maxCap := tbl.journal.MaxCapacity()
			cur := tbl.journal.Cursor()
			if cur >= maxCap || maxCap-cur <= 16<<10 {
				break
			}
			if _, err := tbl.Put(padKey, padVal); err != nil {
				t.Fatal(err)
			}
		}
	}

	fk := []byte(`"val":`)
	ops := make([]FieldDeltaBatchOp, 16)
	for j := range ops {
		ops[j] = FieldDeltaBatchOp{
			Key:      keys[j],
			FieldKey: fk,
			Op:       FieldDeltaAddInt64,
			Operand:  1,
		}
	}
	var expected [numRows]int64
	fallbacks := 0
	const waves = 16
	for wave := range waves {
		for j := range ops {
			row := (j + wave) % numRows
			ops[j].Key = keys[row]
			expected[row]++
		}
		if err := tbl.UpdateJSONIntFieldDirectBatch(ops); err != nil {
			t.Fatal(err)
		}
		for j := range ops {
			if !ops[j].Handled {
				fallbacks++
			}
			if !ops[j].Updated || ops[j].Err != nil {
				t.Fatalf("wave=%d j=%d: %+v", wave, j, ops[j])
			}
		}
	}
	if fallbacks != 0 {
		t.Fatalf("UpdateJSONIntFieldDirectBatch produced %d unhandled fallbacks across %d waves (%d ops), want 0",
			fallbacks, waves, waves*len(ops))
	}
	for i := range numRows {
		raw, found, err := tbl.AppendRaw(nil, keys[i])
		if err != nil || !found {
			t.Fatalf("row %d: found=%v err=%v", i+1, found, err)
		}
		want := fmt.Sprintf(`{"id":%d,"val":%d}`, i+1, expected[i])
		if string(raw) != want {
			t.Fatalf("row %d: got %s, want %s", i+1, raw, want)
		}
	}
}
