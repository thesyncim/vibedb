package storeio

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"testing"

	"github.com/thesyncim/vibejson"
)

func TestClassifyRawStructuralKinds(t *testing.T) {
	cases := []struct {
		name string
		kind StructuralKind
		want bool
	}{
		{"raw", StructuralRaw, false},
		{"timestamp", StructuralTimestamp, true},
		{"uuid", StructuralUUID, true},
		{"ip", StructuralIP, true},
		{"fsst", StructuralFSST, true},
		{"alp", StructuralALP, true},
		{"vrt1", StructuralVRT1, false},
		{"template", StructuralTemplate, true},
		{"unknown_next", StructuralTemplate + 1, false},
		{"unknown_max", StructuralKind(0xff), false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var hdr [structuralHdrLen]byte
			hdr[0] = structuralMagic0
			hdr[1] = structuralMagic1
			hdr[2] = structuralVersion
			hdr[3] = byte(tc.kind)
			binary.LittleEndian.PutUint32(hdr[4:8], 1)
			v := compactStreamView{
				kind:  compactStreamStructural,
				count: 1,
				data:  hdr[:],
			}
			gotKind, gotSub, ok := v.classifyRaw()
			if ok != tc.want {
				t.Fatalf("classifyRaw(%v): ok=%v, want %v", tc.kind, ok, tc.want)
			}
			if tc.want {
				if gotKind != RawStreamStructural || gotSub != uint8(tc.kind) {
					t.Fatalf("classifyRaw(%v): got (%v, %d), want (%v, %d)",
						tc.kind, gotKind, gotSub, RawStreamStructural, uint8(tc.kind))
				}
			} else if gotKind != RawStreamNone || gotSub != 0 {
				t.Fatalf("classifyRaw(%v): got (%v, %d), want (%v, 0)",
					tc.kind, gotKind, gotSub, RawStreamNone)
			}
		})
	}
}

func TestRawStreamPassthroughStructuralTemplate(t *testing.T) {
	const rows = 256
	hosts := []string{"api.example.com", "cdn.vibedb.io", "auth.internal.net", "metrics.prod.local"}
	endpoints := []string{"/v1/users/profile", "/v2/orders/checkout", "/assets/js/bundle.min.js", "/api/events/ingest", "/healthz/ready"}
	records := make([]CommonPrimaryLeafRecord, rows)
	wantURL := make([][]byte, rows)
	wantIP := make([][]byte, rows)
	for i := range rows {
		url := fmt.Sprintf("https://%s%s?req=%08x&ts=%d", hosts[i%len(hosts)], endpoints[(i*3)%len(endpoints)], uint32(i)*2654435761, 1700000000+i)
		ip := fmt.Sprintf("10.%d.%d.%d:%d", 10+(i%200), (i*7)%256, (i*13)%256, 8000+(i%16))
		doc := fmt.Appendf(nil, `{"id":%d,"ip":"%s","url":"%s"}`, i, ip, url)
		records[i] = CommonPrimaryLeafRecord{
			Key:   fmt.Appendf(nil, "k%08d", i),
			Value: CommonPrimaryLeafValue{Inline: doc},
		}
		var err error
		if wantURL[i], err = vibejson.AppendCanonicalize(nil, fmt.Appendf(nil, `"%s"`, url)); err != nil {
			t.Fatal(err)
		}
		if wantIP[i], err = vibejson.AppendCanonicalize(nil, fmt.Appendf(nil, `"%s"`, ip)); err != nil {
			t.Fatal(err)
		}
	}

	storeID := unifiedTestStoreID()
	logicalID, _ := CommonPrimaryLeafLogicalID(0)
	bounds := unifiedTestBounds()
	builder := NewUnifiedPrimaryLeafBuilder()
	payload, err := BuildCompactPrimaryStripePayload(records, builder)
	if err != nil {
		t.Fatal(err)
	}
	extent := int(physicalPageQuantum)
	for extent < PageHeaderSize+len(payload)+PageTrailerSize {
		extent <<= 1
	}
	page := make([]byte, extent)
	if _, err := EncodeCompactPrimaryStripe(
		page,
		CommonPrimaryLeafHeader{StoreID: storeID, Generation: 1, Bucket: 0, PageSize: uint32(extent)},
		records, builder,
	); err != nil {
		t.Fatal(err)
	}
	view, err := OpenCompactPrimaryStripe(
		page, storeID, 0,
		PageRef{Offset: 4096, Length: uint32(extent), LogicalID: logicalID, Generation: 1, Kind: PagePrimaryLeaf},
		1, bounds,
	)
	if err != nil {
		t.Fatal(err)
	}

	filter, err := NewUnifiedProjectionFilter([][]byte{[]byte("/url"), []byte("/ip")})
	if err != nil {
		t.Fatal(err)
	}
	var ws RawStreamWorkspace
	gotRows, streams, ok := ws.ExtractRawColumnStreams(&view, filter)
	if !ok {
		t.Fatal("ExtractRawColumnStreams returned ok=false for template-encoded stripe")
	}
	if gotRows != rows || len(streams) != 2 {
		t.Fatalf("ExtractRawColumnStreams: rows=%d streams=%d, want %d/2", gotRows, len(streams), rows)
	}

	wantCols := []struct {
		name string
		idx  int
		want [][]byte
	}{
		{"url", 0, wantURL},
		{"ip", 1, wantIP},
	}

	sawTemplate := false
	for _, col := range wantCols {
		t.Run(col.name, func(t *testing.T) {
			st := streams[col.idx]
			if st.Kind != RawStreamStructural || StructuralKind(st.SubKind) != StructuralTemplate {
				t.Fatalf("%s stream: kind=%v subKind=%v, want (%v, %v)",
					col.name, st.Kind, StructuralKind(st.SubKind), RawStreamStructural, StructuralTemplate)
			}
			sawTemplate = true

			var rv RawStreamView
			if err := OpenRawColumnStreamInto(&rv, st.Kind, st.SubKind, st.Rows, st.Raw); err != nil {
				t.Fatalf("OpenRawColumnStreamInto: %v", err)
			}
			defer rv.Clear()

			sc := rv.Structural()
			if sc == nil || sc.Kind() != StructuralTemplate {
				t.Fatalf("Structural()=%v, want StructuralTemplate", sc)
			}
			if _, ok := sc.TemplatePage(); !ok {
				t.Fatal("TemplatePage() returned false for StructuralTemplate stream")
			}

			var buf []byte
			for row := range rows {
				var ok bool
				buf, ok = rv.AppendRow(buf[:0], row)
				if !ok {
					t.Fatalf("AppendRow(%d) failed", row)
				}
				if !bytes.Equal(buf, col.want[row]) {
					t.Fatalf("row %d mismatch:\ngot  %s\nwant %s", row, buf, col.want[row])
				}
			}

			// Warm zero-alloc verification: extract + open view + AppendRow across all rows.
			var warmRV RawStreamView
			for range 4 {
				n, sts, ok := ws.ExtractRawColumnStreams(&view, filter)
				if !ok || n != rows {
					t.Fatal("warm extract failed")
				}
				s := sts[col.idx]
				if err := OpenRawColumnStreamInto(&warmRV, s.Kind, s.SubKind, s.Rows, s.Raw); err != nil {
					t.Fatalf("warm open failed: %v", err)
				}
				for row := range rows {
					buf, ok = warmRV.AppendRow(buf[:0], row)
					if !ok {
						t.Fatalf("warm AppendRow(%d) failed", row)
					}
				}
			}
			if allocs := testing.AllocsPerRun(20, func() {
				n, sts, ok := ws.ExtractRawColumnStreams(&view, filter)
				if !ok || n != rows {
					t.Fatal("extract failed")
				}
				s := sts[col.idx]
				if err := OpenRawColumnStreamInto(&warmRV, s.Kind, s.SubKind, s.Rows, s.Raw); err != nil {
					t.Fatalf("open failed: %v", err)
				}
				for row := range rows {
					buf, ok = warmRV.AppendRow(buf[:0], row)
					if !ok {
						t.Fatalf("AppendRow(%d) failed", row)
					}
				}
			}); allocs != 0 {
				t.Fatalf("%s warm passthrough allocs/run = %.2f, want 0", col.name, allocs)
			}

			// Corrupt / mismatched streams must be rejected.
			t.Run("reject_corrupt", func(t *testing.T) {
				var badRV RawStreamView
				// Truncated.
				if err := OpenRawColumnStreamInto(&badRV, st.Kind, st.SubKind, st.Rows, st.Raw[:len(st.Raw)-1]); !errors.Is(err, ErrRawStreamInvalid) {
					t.Fatalf("truncated: err=%v, want ErrRawStreamInvalid", err)
				}
				// Trailing byte.
				trailing := append(bytes.Clone(st.Raw), 0)
				if err := OpenRawColumnStreamInto(&badRV, st.Kind, st.SubKind, st.Rows, trailing); !errors.Is(err, ErrRawStreamInvalid) {
					t.Fatalf("trailing: err=%v, want ErrRawStreamInvalid", err)
				}
				// Wrong subKind.
				if err := OpenRawColumnStreamInto(&badRV, st.Kind, uint8(StructuralFSST), st.Rows, st.Raw); !errors.Is(err, ErrRawStreamInvalid) {
					t.Fatalf("wrong subKind: err=%v, want ErrRawStreamInvalid", err)
				}
				// Wrong row count.
				if err := OpenRawColumnStreamInto(&badRV, st.Kind, st.SubKind, st.Rows-1, st.Raw); !errors.Is(err, ErrRawStreamInvalid) {
					t.Fatalf("wrong rows: err=%v, want ErrRawStreamInvalid", err)
				}
				// Corrupted VTP1 payload bytes (flip structural kind / magic / body).
				corruptBody := bytes.Clone(st.Raw)
				corruptBody[len(corruptBody)-1] ^= 0xff
				corruptBody[len(corruptBody)/2] ^= 0x55
				if err := OpenRawColumnStreamInto(&badRV, st.Kind, st.SubKind, st.Rows, corruptBody); !errors.Is(err, ErrRawStreamInvalid) {
					t.Fatalf("corrupt body: err=%v, want ErrRawStreamInvalid", err)
				}
			})
		})
	}
	if !sawTemplate {
		t.Fatal("expected at least one StructuralTemplate stream")
	}
}
