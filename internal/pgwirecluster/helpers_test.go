package pgwirecluster

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/thesyncim/vibedb/pgwire"
)

const (
	oidBool        int32 = 16
	oidInt8        int32 = 20
	oidInt2        int32 = 21
	oidInt4        int32 = 23
	oidText        int32 = 25
	oidJSON        int32 = 114
	oidFloat8      int32 = 701
	oidBPChar      int32 = 1042
	oidVarchar     int32 = 1043
	oidName        int32 = 19
	oidDate        int32 = 1082
	oidTime        int32 = 1083
	oidTimestamp   int32 = 1114
	oidTimestamptz int32 = 1184
	oidInterval    int32 = 1186
	oidTimetz      int32 = 1266
	oidNumeric     int32 = 1700
	oidUUID        int32 = 2950
	oidJSONB       int32 = 3802

	formatText   = pgwire.FormatText
	formatBinary = pgwire.FormatBinary
	msgDataRow   = pgwire.MsgDataRow
)

type column struct {
	name string
	typ  columnType
}

type columnType struct {
	oid int32
}

var (
	typeBool        = columnType{oid: oidBool}
	typeInt2        = columnType{oid: oidInt2}
	typeInt4        = columnType{oid: oidInt4}
	typeInt8        = columnType{oid: oidInt8}
	typeFloat8      = columnType{oid: oidFloat8}
	typeText        = columnType{oid: oidText}
	typeVarchar     = columnType{oid: oidVarchar}
	typeName        = columnType{oid: oidName}
	typeBPChar      = columnType{oid: oidBPChar}
	typeJSON        = columnType{oid: oidJSON}
	typeJSONB       = columnType{oid: oidJSONB}
	typeNumeric     = columnType{oid: oidNumeric}
	typeDate        = columnType{oid: oidDate}
	typeTime        = columnType{oid: oidTime}
	typeTimetz      = columnType{oid: oidTimetz}
	typeTimestamp   = columnType{oid: oidTimestamp}
	typeTimestamptz = columnType{oid: oidTimestamptz}
	typeInterval    = columnType{oid: oidInterval}
	typeUUID        = columnType{oid: oidUUID}
)

func directCols(cols []column) []pgwire.DirectColumn {
	out := make([]pgwire.DirectColumn, len(cols))
	for i, c := range cols {
		out[i] = pgwire.DirectColumn{OID: c.typ.oid}
	}
	return out
}

func TestLane30JTimestampCacheAndIPv4Parity(t *testing.T) {
	var plan cwptColPlan
	plan.reset()
	micros := []int64{
		0,
		1,
		500_000,
		999_999,
		1_000_000,
		1_234_567,
		-1,
		-1_000_500,
		789_012_345_000_000,
		789_012_345_123_000,
		789_012_345_123_456,
	}
	var got, want []byte
	for _, m := range micros {
		for _, withTZ := range []bool{false, true} {
			got = appendPGMicrosTextCached(got[:0], &plan, m, withTZ)
			want = appendPGMicrosTextRef(want[:0], m, withTZ)
			if !bytes.Equal(got, want) {
				t.Fatalf("micros=%d tz=%v: got %q want %q", m, withTZ, got[4:], want[4:])
			}
		}
	}

	ips := [][4]byte{{0, 0, 0, 0}, {10, 0, 1, 255}, {192, 168, 100, 7}}
	wants := []string{"0.0.0.0", "10.0.1.255", "192.168.100.7"}
	for i, ip := range ips {
		out := appendIPv4Field(nil, ip, false, false)
		if string(out[4:]) != wants[i] {
			t.Fatalf("ip=%v: got %q want %q", ip, out[4:], wants[i])
		}
		outQ := appendIPv4Field(nil, ip, true, false)
		if string(outQ[4:]) != `"`+wants[i]+`"` {
			t.Fatalf("ip quoted=%v: got %q", ip, outQ[4:])
		}
		outJ := appendIPv4Field(nil, ip, true, true)
		if outJ[4] != 1 || string(outJ[5:]) != `"`+wants[i]+`"` {
			t.Fatalf("ip jsonb=%v: got %q", ip, outJ[4:])
		}
	}
}

func appendPGMicrosTextRef(dst []byte, pgMicros int64, withTZ bool) []byte {
	unixMicros := pgMicros + pgwire.PGEpochUnix*1_000_000
	sec := unixMicros / 1_000_000
	rem := unixMicros % 1_000_000
	if rem < 0 {
		rem += 1_000_000
		sec--
	}
	days := sec / 86400
	daySec := sec % 86400
	if daySec < 0 {
		daySec += 86400
		days--
	}
	y, m, d := pgwire.CivilFromDays(days)
	h := int(daySec / 3600)
	mi := int((daySec % 3600) / 60)
	se := int(daySec % 60)
	at := len(dst)
	dst = append(dst, 0, 0, 0, 0)
	dst = append(pgwire.AppendISODate(dst, y, m, d), ' ')
	dst = pgwire.AppendISOTime(dst, h, mi, se, int(rem))
	if withTZ {
		dst = append(dst, "+00"...)
	}
	binary.BigEndian.PutUint32(dst[at:], uint32(len(dst)-at-4))
	return dst
}

func TestLane31BColwireJSONBBinInt(t *testing.T) {
	cases := []int64{0, 1, 9, 10, 99, 100, -1, -42, -9223372036854775808, 9223372036854775807}
	for _, v := range cases {
		got, err := appendDirectInt(make([]byte, 0, 32), v, pgwire.OpJSONBBinary)
		if err != nil {
			t.Fatalf("v=%d err=%v", v, err)
		}
		ref := pgwire.AppendIntField(make([]byte, 0, 32), v)
		ref = append(ref, 0)
		copy(ref[5:], ref[4:len(ref)-1])
		ref[4] = 1
		ref[3]++
		if !bytes.Equal(got, ref) {
			t.Fatalf("v=%d got=%x want=%x", v, got, ref)
		}
	}
}

func BenchmarkLane30JCWPTTextHelpers(b *testing.B) {
	const n = 1000
	dst := make([]byte, 0, 256<<10)
	b.Run("cwpt_ts_same_sec_1000", func(b *testing.B) {
		var plan cwptColPlan
		plan.reset()
		b.ReportAllocs()
		for b.Loop() {
			dst = dst[:0]
			for i := range n {
				dst = appendPGMicrosTextCached(dst, &plan, 789_012_345_000_000+int64(i*100), true)
			}
		}
	})
	b.Run("cwpt_ipv4_1000", func(b *testing.B) {
		ip := [4]byte{192, 168, 42, 123}
		b.ReportAllocs()
		for b.Loop() {
			dst = dst[:0]
			for range n {
				dst = appendIPv4Field(dst, ip, false, false)
			}
		}
	})
}

func BenchmarkLane31BColwireDirectIntJSONBBin(b *testing.B) {
	dst := make([]byte, 0, 64*1024)
	b.ReportAllocs()
	for b.Loop() {
		dst = dst[:0]
		for i := range int64(256) {
			var err error
			dst, err = appendDirectInt(dst, i*1234567-987654, pgwire.OpJSONBBinary)
			if err != nil {
				b.Fatal(err)
			}
		}
	}
}
