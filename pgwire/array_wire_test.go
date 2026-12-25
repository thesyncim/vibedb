package pgwire

import (
	"encoding/hex"
	"testing"

	"github.com/thesyncim/vibedb/query"
)

func TestArrayWireMatchesPostgres(t *testing.T) {
	for _, tc := range []struct {
		element columnType
		raw     string
		text    string
		binary  string
	}{
		{typeInt4, `[1,-2,null]`, `{1,-2,NULL}`,
			"00000001" + "00000001" + "00000017" + "00000003" + "00000001" + "00000004" + "00000001" + "00000004" + "fffffffe" + "ffffffff"},
		{typeText, `["a","","b c","n\"q\\","NULL","é,","x}","[1,2]"]`, `{a,"","b c","n\"q\\","NULL","é,","x}","[1,2]"}`, ""},
		{typeText, `["ab"]`, `{ab}`,
			"00000001" + "00000000" + "00000019" + "00000001" + "00000001" + "00000002" + "6162"},
		{typeBool, `[true,false]`, `{t,f}`, ""},
		{typeJSON, `[{"a":[1,2],"b":"]"},[3]]`, `{"{\"a\":[1,2],\"b\":\"]\"}",[3]}`, ""},
		{typeInt2, `[1,-1]`, `{1,-1}`, "00000001" + "00000000" + "00000015" + "00000002" + "00000001" + "00000002" + "0001" + "00000002" + "ffff"},
		{typeFloat8, `[1.5,2]`, `{1.5,2}`, "00000001" + "00000000" + "000002bd" + "00000002" + "00000001" + "00000008" + "3ff8000000000000" + "00000008" + "4000000000000000"},
		{typeNumeric, `[1.50,20000]`, `{1.50,20000}`, "00000001" + "00000000" + "000006a4" + "00000002" + "00000001" +
			"0000000c" + "0002000000000002" + "00011388" + "0000000a" + "0001000100000000" + "0002"},
		{typeUUID, `["a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"]`, `{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11}`,
			"00000001" + "00000000" + "00000b86" + "00000001" + "00000001" + "00000010" + "a0eebc999c0b4ef8bb6d6bb9bd380a11"},
		{typeTimestamp, `["2020-01-05T10:11:12.000000Z"]`, `{"2020-01-05 10:11:12"}`, ""},
		{typeInt8, `[]`, `{}`, "00000000" + "00000000" + "00000014"},
	} {
		array, ok := arrayOf(tc.element)
		if !ok {
			t.Fatalf("oid %d has no array type", tc.element.oid)
		}
		cell := query.JSONValueCell([]byte(tc.raw))
		for format, want := range []string{tc.text, tc.binary} {
			if want == "" {
				continue
			}
			got, err := newArrayEncoder(array.oid, int16(format)).appendArray(nil, &cell, maxDataRowBytes)
			if err != nil {
				t.Fatalf("%s: %v", tc.raw, err)
			}
			value := string(got[4:])
			if format == formatBinary {
				value = hex.EncodeToString(got[4:])
			}
			if value != want {
				t.Errorf("%s format %d = %s, want %s", tc.raw, format, value, want)
			}
		}
	}
}
