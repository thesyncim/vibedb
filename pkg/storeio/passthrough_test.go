package storeio

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"net/netip"
	"runtime/debug"
	"slices"
	"testing"

	"github.com/thesyncim/vibecodec/structural"
	"github.com/thesyncim/vibejson"
)

func raceDetectorEnabled() bool {
	bi, ok := debug.ReadBuildInfo()
	if !ok {
		return false
	}
	for _, s := range bi.Settings {
		if s.Key == "-race" {
			return s.Value == "true"
		}
	}
	return false
}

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

func openTemplateRawStream(t *testing.T, values [][]byte) RawStreamView {
	t.Helper()
	var sc StructuralScratch
	raw, kind := structural.TryEncodeTemplate(nil, values, 1<<20, &sc.inner)
	if !kind {
		t.Fatalf("TryEncodeTemplate failed to encode %d rows", len(values))
	}
	var enc compactStreamEncoding
	enc.kind = compactStreamStructural
	enc.count = len(values)
	enc.data = raw
	frame, err := enc.appendBinary(nil)
	if err != nil {
		t.Fatalf("appendBinary: %v", err)
	}
	var rv RawStreamView
	if err := OpenRawColumnStreamInto(&rv, RawStreamStructural, uint8(StructuralTemplate), len(values), frame); err != nil {
		t.Fatalf("OpenRawColumnStreamInto: %v", err)
	}
	return rv
}

func TestRawStreamTemplateIPAndUUID(t *testing.T) {
	t.Run("ipv4", func(t *testing.T) {
		const rows = 256
		vals := make([][]byte, rows)
		wantAddrs := make([][4]byte, rows)
		var target [16]byte
		var wantTargetRows []uint32
		for i := range rows {
			a := [4]byte{10, byte(i % 4), byte((i / 4) % 8), byte(1 + (i % 5))}
			wantAddrs[i] = a
			vals[i] = fmt.Appendf(nil, "%d.%d.%d.%d", a[0], a[1], a[2], a[3])
			if i == 3 {
				copy(target[:4], a[:])
			}
		}
		for i, a := range wantAddrs {
			if a == [4]byte(target[:4]) {
				wantTargetRows = append(wantTargetRows, uint32(i))
			}
		}

		rv := openTemplateRawStream(t, vals)
		defer rv.Clear()

		for i, want := range wantAddrs {
			got, ok := rv.IPv4Bytes(i)
			if !ok || got != want {
				t.Fatalf("IPv4Bytes(%d) = (%v, %v), want (%v, true)", i, got, ok, want)
			}
		}
		if _, ok := rv.IPv4Bytes(-1); ok {
			t.Fatal("IPv4Bytes(-1) should fail")
		}
		if _, ok := rv.IPv4Bytes(rows); ok {
			t.Fatal("IPv4Bytes(rows) should fail")
		}
		if _, ok := rv.UUIDBytes(0); ok {
			t.Fatal("UUIDBytes on IPv4 template should return false")
		}

		cnt, err := rv.CountIPEq(target, 4)
		if err != nil || cnt != len(wantTargetRows) {
			t.Fatalf("CountIPEq(v4) = (%d, %v), want (%d, nil)", cnt, err, len(wantTargetRows))
		}
		gotRows, err := rv.FilterIPEqInto(nil, target, 4)
		if err != nil || !slices.Equal(gotRows, wantTargetRows) {
			t.Fatalf("FilterIPEqInto(v4) = (%v, %v), want (%v, nil)", gotRows, err, wantTargetRows)
		}
		// Wrong IP size returns zero matches (not an error).
		if cnt, err := rv.CountIPEq(target, 16); err != nil || cnt != 0 {
			t.Fatalf("CountIPEq(v6 on v4 template) = (%d, %v), want (0, nil)", cnt, err)
		}
		// Invalid size fails closed.
		if _, err := rv.CountIPEq(target, 8); !errors.Is(err, ErrRawStreamInvalid) {
			t.Fatalf("CountIPEq(size=8) err=%v, want ErrRawStreamInvalid", err)
		}

		// Warm zero-alloc check (sync.Pool drops entries under -race).
		filterBuf := make([]uint32, 0, rows)
		if !raceDetectorEnabled() {
			if allocs := testing.AllocsPerRun(50, func() {
				_, _ = rv.IPv4Bytes(7)
				if _, err := rv.CountIPEq(target, 4); err != nil {
					t.Fatal(err)
				}
				var err error
				if filterBuf, err = rv.FilterIPEqInto(filterBuf, target, 4); err != nil {
					t.Fatal(err)
				}
			}); allocs != 0 {
				t.Fatalf("IPv4 template warm allocs/run = %.2f, want 0", allocs)
			}
		}
	})

	t.Run("ipv6", func(t *testing.T) {
		const rows = 128
		vals := make([][]byte, rows)
		var target [16]byte
		var wantRows []uint32
		for i := range rows {
			// Use canonical RFC 5952 IPv6 (matching structural.ParseIPStrict).
			raw := fmt.Sprintf("2001:db8::%x:%x", i%4, 1+i%6)
			parsed := netip.MustParseAddr(raw)
			if i == 12 {
				// Non-canonical spelling for target must not falsely match.
				vals[i] = []byte("2001:0db8::1")
				continue
			}
			vals[i] = []byte(parsed.String())
			addr := parsed.As16()
			if i == 0 {
				target = addr
			}
			if addr == target {
				wantRows = append(wantRows, uint32(i))
			}
		}

		rv := openTemplateRawStream(t, vals)
		defer rv.Clear()

		if _, ok := rv.IPv4Bytes(0); ok {
			t.Fatal("IPv4Bytes on IPv6 template should return false")
		}
		cnt, err := rv.CountIPEq(target, 16)
		if err != nil || cnt != len(wantRows) {
			t.Fatalf("CountIPEq(v6) = (%d, %v), want (%d, nil)", cnt, err, len(wantRows))
		}
		gotRows, err := rv.FilterIPEqInto(nil, target, 16)
		if err != nil || !slices.Equal(gotRows, wantRows) {
			t.Fatalf("FilterIPEqInto(v6) = (%v, %v), want (%v, nil)", gotRows, err, wantRows)
		}
	})

	t.Run("uuid_cases_and_invalid", func(t *testing.T) {
		target := [16]byte{0x55, 0x0e, 0x84, 0x00, 0xe2, 0x9b, 0x41, 0xd4, 0xa7, 0x16, 0x44, 0x66, 0x55, 0x44, 0x00, 0x00}
		lower := structural.FormatUUID(nil, target[:], false)
		upper := structural.FormatUUID(nil, target[:], true)
		mixed := []byte("550E8400-e29b-41d4-a716-446655440000")
		digitsOnly := [16]byte{0x12, 0x34, 0x56, 0x78, 0x90, 0x12, 0x34, 0x56, 0x78, 0x90, 0x12, 0x34, 0x56, 0x78, 0x90, 0x12}
		digitsText := structural.FormatUUID(nil, digitsOnly[:], false)

		vals := make([][]byte, 0, 128)
		var wantTarget, wantDigits []uint32
		for i := range 128 {
			switch i % 8 {
			case 0:
				vals = append(vals, lower)
				wantTarget = append(wantTarget, uint32(i))
			case 1:
				vals = append(vals, upper)
				wantTarget = append(wantTarget, uint32(i))
			case 2:
				vals = append(vals, mixed) // rejected: mixed case within one UUID
			case 3:
				vals = append(vals, digitsText)
				wantDigits = append(wantDigits, uint32(i))
			default:
				vals = append(vals, fmt.Appendf(nil, "550e8400-e29b-41d4-a716-44665544%04x", 0x1000+i))
			}
		}

		rv := openTemplateRawStream(t, vals)
		defer rv.Clear()

		if got, ok := rv.UUIDBytes(0); !ok || got != target {
			t.Fatalf("UUIDBytes(lower) = (%x, %v), want (%x, true)", got, ok, target)
		}
		if got, ok := rv.UUIDBytes(1); !ok || got != target {
			t.Fatalf("UUIDBytes(upper) = (%x, %v), want (%x, true)", got, ok, target)
		}
		if _, ok := rv.UUIDBytes(2); ok {
			t.Fatal("UUIDBytes(mixed-case) should fail closed")
		}
		if got, ok := rv.UUIDBytes(3); !ok || got != digitsOnly {
			t.Fatalf("UUIDBytes(digitsOnly) = (%x, %v), want (%x, true)", got, ok, digitsOnly)
		}
		if _, ok := rv.UUIDBytes(-1); ok {
			t.Fatal("UUIDBytes(-1) should fail")
		}
		if _, ok := rv.UUIDBytes(len(vals)); ok {
			t.Fatal("UUIDBytes(len) should fail")
		}

		cnt, err := rv.CountUUIDEq(target)
		if err != nil || cnt != len(wantTarget) {
			t.Fatalf("CountUUIDEq(target) = (%d, %v), want (%d, nil)", cnt, err, len(wantTarget))
		}
		gotRows, err := rv.FilterUUIDEqInto(nil, target)
		if err != nil || !slices.Equal(gotRows, wantTarget) {
			t.Fatalf("FilterUUIDEqInto(target) = (%v, %v), want (%v, nil)", gotRows, err, wantTarget)
		}
		cntD, err := rv.CountUUIDEq(digitsOnly)
		if err != nil || cntD != len(wantDigits) {
			t.Fatalf("CountUUIDEq(digits) = (%d, %v), want (%d, nil)", cntD, err, len(wantDigits))
		}
		gotD, err := rv.FilterUUIDEqInto(nil, digitsOnly)
		if err != nil || !slices.Equal(gotD, wantDigits) {
			t.Fatalf("FilterUUIDEqInto(digits) = (%v, %v), want (%v, nil)", gotD, err, wantDigits)
		}

		// Warm zero-alloc check (sync.Pool drops entries under -race).
		filterBuf := make([]uint32, 0, len(vals))
		if !raceDetectorEnabled() {
			if allocs := testing.AllocsPerRun(50, func() {
				_, _ = rv.UUIDBytes(0)
				if _, err := rv.CountUUIDEq(target); err != nil {
					t.Fatal(err)
				}
				var err error
				if filterBuf, err = rv.FilterUUIDEqInto(filterBuf, target); err != nil {
					t.Fatal(err)
				}
			}); allocs != 0 {
				t.Fatalf("UUID template warm allocs/run = %.2f, want 0", allocs)
			}
		}
	})

	t.Run("non_ip_and_corrupt_fail_closed", func(t *testing.T) {
		vals := make([][]byte, 64)
		for i := range vals {
			vals[i] = fmt.Appendf(nil, "https://example.com/item/%04d", i)
		}
		rv := openTemplateRawStream(t, vals)
		defer rv.Clear()

		var ip [16]byte
		copy(ip[:4], []byte{10, 0, 0, 1})
		if _, ok := rv.IPv4Bytes(0); ok {
			t.Fatal("IPv4Bytes on URL template should return false")
		}
		if _, ok := rv.UUIDBytes(0); ok {
			t.Fatal("UUIDBytes on URL template should return false")
		}
		if cnt, err := rv.CountIPEq(ip, 4); err != nil || cnt != 0 {
			t.Fatalf("CountIPEq(URL template) = (%d, %v), want (0, nil)", cnt, err)
		}
		if got, err := rv.FilterIPEqInto(nil, ip, 4); err != nil || len(got) != 0 {
			t.Fatalf("FilterIPEqInto(URL template) = (%v, %v), want ([], nil)", got, err)
		}
		if cnt, err := rv.CountUUIDEq(ip); err != nil || cnt != 0 {
			t.Fatalf("CountUUIDEq(URL template) = (%d, %v), want (0, nil)", cnt, err)
		}
		if got, err := rv.FilterUUIDEqInto(nil, ip); err != nil || len(got) != 0 {
			t.Fatalf("FilterUUIDEqInto(URL template) = (%v, %v), want ([], nil)", got, err)
		}

		// Zero / corrupt RawStreamView with StructuralTemplate kind must fail closed.
		var corrupt RawStreamView
		corrupt.kind = RawStreamStructural
		corrupt.rows = 4
		corrupt.st.kind = StructuralTemplate
		if _, err := corrupt.CountIPEq(ip, 4); !errors.Is(err, ErrRawStreamInvalid) {
			t.Fatalf("corrupt CountIPEq err=%v, want ErrRawStreamInvalid", err)
		}
		if _, err := corrupt.FilterIPEqInto(nil, ip, 4); !errors.Is(err, ErrRawStreamInvalid) {
			t.Fatalf("corrupt FilterIPEqInto err=%v, want ErrRawStreamInvalid", err)
		}
		if _, err := corrupt.CountUUIDEq(ip); !errors.Is(err, ErrRawStreamInvalid) {
			t.Fatalf("corrupt CountUUIDEq err=%v, want ErrRawStreamInvalid", err)
		}
		if _, err := corrupt.FilterUUIDEqInto(nil, ip); !errors.Is(err, ErrRawStreamInvalid) {
			t.Fatalf("corrupt FilterUUIDEqInto err=%v, want ErrRawStreamInvalid", err)
		}
		if _, ok := corrupt.IPv4Bytes(0); ok {
			t.Fatal("corrupt IPv4Bytes should return false")
		}
		if _, ok := corrupt.UUIDBytes(0); ok {
			t.Fatal("corrupt UUIDBytes should return false")
		}
	})
}
