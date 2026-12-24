package durable

import (
	"bytes"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/internal/pageio"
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
			got, unch, ok := spliceCanonicalJSONIntField(buf[:0], []byte(tc.doc), []byte(tc.fieldKey), tc.op, tc.operand)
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
	allocs := testing.AllocsPerRun(100, func() {
		out, _, ok := spliceCanonicalJSONIntField(buf[:0], doc, fk, FieldDeltaAddInt64, 1)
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
					tbl.syncJournalLane(), tbl.journal != nil, tbl.primaryUnifiedOverlay != nil,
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
			allocs := testing.AllocsPerRun(20, func() {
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
