package shardservice

import (
	"bytes"
	"encoding/base64"
	"errors"
	"io"
	"reflect"
	"strings"
	"testing"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
)

func TestSQLDiagnosticEnvelopeRoundTripIsLossless(t *testing.T) {
	want := SQLDiagnostic{
		Code: "22P02", Message: "invalid café ☕", Hint: "use vérité",
		Position: 7, HasPosition: true,
	}
	response, ok := newSQLDiagnosticResponse(want)
	if !ok {
		t.Fatal("valid SQL diagnostic was not encoded")
	}
	first := encodeResponse(t, response)
	decoded, err := DecodeResponse(bytes.NewReader(first))
	if err != nil {
		t.Fatalf("DecodeResponse: %v", err)
	}
	got, ok := decoded.SQLDiagnostic()
	if !ok || got != want {
		t.Fatalf("SQLDiagnostic = (%+v, %v), want (%+v, true)", got, ok, want)
	}
	if second := encodeResponse(t, decoded); !bytes.Equal(second, first) {
		t.Fatalf("diagnostic encoding is not deterministic:\nfirst  %x\nsecond %x", first, second)
	}

	zero, ok := newSQLDiagnosticResponse(SQLDiagnostic{
		Code: "42601", Message: "at beginning", HasPosition: true,
	})
	if !ok {
		t.Fatal("present byte position zero was rejected")
	}
	if got, ok := zero.SQLDiagnostic(); !ok || !got.HasPosition || got.Position != 0 {
		t.Fatalf("zero SQL position = (%+v, %v), want present zero", got, ok)
	}

	const golden = "VDBSQL:ATIyMDEyAQAAAAkAEGRpdmlzaW9uIGJ5IHplcm8AAA"
	got, ok = NewErrorResponse(ErrorMalformedRequest, golden).SQLDiagnostic()
	if !ok || got.Code != "22012" || got.Message != "division by zero" ||
		!got.HasPosition || got.Position != 9 {
		t.Fatalf("golden SQL diagnostic = (%+v, %v)", got, ok)
	}
}

func TestSQLDiagnosticEnvelopeBoundsAndUTF8(t *testing.T) {
	maximal := strings.Repeat("界", 1365) + "x"
	if len(maximal) != maxSQLDiagnosticFieldBytes {
		t.Fatalf("test field length = %d", len(maximal))
	}
	response, ok := newSQLDiagnosticResponse(SQLDiagnostic{
		Code: "22003", Message: maximal, Hint: maximal,
	})
	if !ok {
		t.Fatal("maximal UTF-8 diagnostic was rejected")
	}
	got, ok := response.SQLDiagnostic()
	if !ok || got.Message != maximal || got.Hint != maximal {
		t.Fatal("maximal diagnostic was not lossless")
	}

	invalid := []SQLDiagnostic{
		{Code: "22003", Message: strings.Repeat("x", maxSQLDiagnosticFieldBytes+1)},
		{Code: "22003", Message: "ok", Hint: strings.Repeat("x", maxSQLDiagnosticFieldBytes+1)},
		{Code: "2200x", Message: "bad state"},
		{Code: "22003", Message: string([]byte{0xff})},
		{Code: "22003", Message: "bad absent position", Position: 1},
		{Code: "22003"},
	}
	for _, diagnostic := range invalid {
		if _, ok := newSQLDiagnosticResponse(diagnostic); ok {
			t.Fatalf("invalid diagnostic encoded: %+v", diagnostic)
		}
	}
}

func TestSQLDiagnosticReservedEnvelopeFailsClosed(t *testing.T) {
	invalid := []string{
		sqlDiagnosticEnvelopePrefix,
		sqlDiagnosticEnvelopePrefix + "!not-base64!",
		sqlDiagnosticEnvelopePrefix + base64.RawStdEncoding.EncodeToString(
			[]byte{sqlDiagnosticEnvelopeVersion + 1, '2', '2', '0', '0', '3', 0, 0, 1, 'x', 0, 0},
		),
		sqlDiagnosticEnvelopePrefix + strings.Repeat("A", maxSQLDiagnosticEncodedBytes+1),
	}
	for _, message := range invalid {
		response := NewErrorResponse(ErrorMalformedRequest, message)
		if _, ok := response.SQLDiagnostic(); ok {
			t.Fatalf("malformed reserved message decoded: %q", message)
		}
		encoded := encodeResponse(t, response)
		decoded, err := DecodeResponse(bytes.NewReader(encoded))
		if err != nil || decoded.ErrorMessage != message {
			t.Fatalf("legacy reserved-looking message round trip = (%+v, %v), want %q", decoded, err, message)
		}
		if _, ok := decoded.SQLDiagnostic(); ok {
			t.Fatalf("malformed network text decoded as SQL diagnostic: %q", message)
		}
	}

	valid, ok := newSQLDiagnosticResponse(SQLDiagnostic{Code: "22012", Message: "division by zero"})
	if !ok {
		t.Fatal("valid diagnostic did not encode")
	}
	valid.ErrorKind = ErrorResourceLimit
	decoded, err := DecodeResponse(bytes.NewReader(encodeResponse(t, valid)))
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := decoded.SQLDiagnostic(); ok {
		t.Fatal("envelope on a non-malformed error kind became a SQL diagnostic")
	}
}

func TestLegacyResponsesKeepExactWireAndLayout(t *testing.T) {
	legacy := NewErrorResponse(ErrorMalformedRequest, "plain legacy error")
	got := encodeResponse(t, legacy)
	var body encbuf
	body.u8(wireVersion)
	body.u8(uint8(ResponseError))
	body.u8(uint8(ErrorMalformedRequest))
	body.str("plain legacy error")
	body.u8(0)
	want := rawFrame(tagResponse, body.b)
	if !bytes.Equal(got, want) {
		t.Fatalf("legacy response bytes changed:\n got %x\nwant %x", got, want)
	}
	decoded, err := DecodeResponse(bytes.NewReader(got))
	if err != nil {
		t.Fatalf("DecodeResponse: %v", err)
	}
	if _, ok := decoded.SQLDiagnostic(); ok || decoded.ErrorMessage != legacy.ErrorMessage {
		t.Fatalf("plain malformed request became a SQL diagnostic: %+v", decoded)
	}

	// Keep this shape independent of ShardResponse so an added transport field
	// makes the layout gate fail on every architecture, including 386.
	type legacyShardResponseLayout struct {
		Kind            ResponseKind
		Columns         []Column
		Rows            colwire.Rows
		Records         [][]Cell
		RowBatch        RowBatchReply
		RowsAffected    int64
		ErrorKind       ErrorKind
		ErrorMessage    string
		HasReadPosition bool
		ReadPosition    Position
		DocumentScan    DocumentScanReply
		Transaction     TransactionReply
		Exchange        ExchangeReply
		CursorID        uint64
	}
	if got, want := unsafe.Sizeof(ShardResponse{}), unsafe.Sizeof(legacyShardResponseLayout{}); got != want {
		t.Fatalf("ShardResponse size = %d, want legacy %d", got, want)
	}
	actual, expected := reflect.TypeOf(ShardResponse{}), reflect.TypeOf(legacyShardResponseLayout{})
	for i := 0; i < expected.NumField(); i++ {
		wantField := expected.Field(i)
		gotField, ok := actual.FieldByName(wantField.Name)
		if !ok || gotField.Offset != wantField.Offset || gotField.Type != wantField.Type {
			t.Fatalf("ShardResponse field %s layout = (%v, %d, %v), want (%v, %d, %v)",
				wantField.Name, ok, gotField.Offset, gotField.Type, true, wantField.Offset, wantField.Type)
		}
	}

	completion := CompletionResponse(1)
	if allocations := alloctest.PerRun(1000, func() {
		if err := EncodeResponse(io.Discard, completion); err != nil {
			panic(err)
		}
	}); allocations > 1 {
		t.Fatalf("ordinary success EncodeResponse allocations = %v, want at most the legacy 1", allocations)
	}
}

// assignmentError is what the driver reports for a value without an assignment
// cast to its column's type.
type assignmentError struct{}

func (assignmentError) Error() string {
	return `column "b" is of type boolean but expression is of type integer`
}
func (assignmentError) SQLState() string { return "42804" }
func (assignmentError) Unwrap() error    { return store.ErrSchemaViolation }

func TestClassifyErrorCarriesKnownSQLDiagnosticsOnly(t *testing.T) {
	tests := []struct {
		name     string
		err      error
		code     string
		position int
	}{
		{"division", &query.ScalarDivisionByZeroError{Pos: 9}, "22012", 9},
		{"assignment", assignmentError{}, "42804", 0},
		{"range", &query.ScalarNumericRangeError{Pos: 8, Operation: "power", Requested: 2, Limit: 1}, "22003", 8},
		{"invalid_text", &query.ScalarInvalidTextError{Pos: 7, Target: "BOOLEAN"}, "22P02", 7},
		{"schema", &store.SchemaViolationError{Path: "/n", Expected: store.SchemaNumber}, "23514", 0},
		{"not_null", &store.SchemaViolationError{Path: "/n", Expected: store.SchemaNumber, Missing: true}, "23502", 0},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			message := test.err.Error()
			if test.name == "division" {
				message = "division by zero" // PostgreSQL's text
			}
			response := classifyError(test.err)
			diagnostic, ok := response.SQLDiagnostic()
			if !ok || diagnostic.Code != test.code || diagnostic.Message != message {
				t.Fatalf("classifyError = %+v / %+v, want %s / %q", response, diagnostic, test.code, message)
			}
			if test.position != 0 && (!diagnostic.HasPosition || diagnostic.Position != test.position) {
				t.Fatalf("position = (%d, %v), want (%d, true)", diagnostic.Position, diagnostic.HasPosition, test.position)
			}
		})
	}

	unknown := errors.New("private implementation failure")
	response := classifyError(unknown)
	if response.ErrorKind != ErrorMalformedRequest || response.ErrorMessage != unknown.Error() {
		t.Fatalf("unknown classification = %+v", response)
	}
	if _, ok := response.SQLDiagnostic(); ok {
		t.Fatal("unknown error acquired a SQL diagnostic")
	}
	resource := classifyError(query.ErrResultBudget)
	if resource.ErrorKind != ErrorResourceLimit || resource.ErrorMessage != query.ErrResultBudget.Error() {
		t.Fatalf("resource classification changed: %+v", resource)
	}
}

func TestShardResponseLayoutMatchesLegacyOn32And64Bit(t *testing.T) {
	type fieldSpec struct {
		name string
		typ  reflect.Type
	}
	var sizeAlign func(typ reflect.Type, word, maxAlign uintptr) (uintptr, uintptr)
	sizeAlign = func(typ reflect.Type, word, maxAlign uintptr) (uintptr, uintptr) {
		switch typ.Kind() {
		case reflect.Bool, reflect.Int8, reflect.Uint8:
			return 1, 1
		case reflect.Int16, reflect.Uint16:
			return 2, 2
		case reflect.Int32, reflect.Uint32, reflect.Float32:
			return 4, 4
		case reflect.Int64, reflect.Uint64, reflect.Float64:
			a := uintptr(8)
			if a > maxAlign {
				a = maxAlign
			}
			return 8, a
		case reflect.Int, reflect.Uint, reflect.Uintptr, reflect.Pointer, reflect.UnsafePointer, reflect.Chan, reflect.Map, reflect.Func:
			return word, word
		case reflect.String:
			return 2 * word, word
		case reflect.Slice:
			return 3 * word, word
		case reflect.Array:
			es, ea := sizeAlign(typ.Elem(), word, maxAlign)
			return es * uintptr(typ.Len()), ea
		case reflect.Struct:
			var offset uintptr
			var align uintptr = 1
			for i := 0; i < typ.NumField(); i++ {
				fs, fa := sizeAlign(typ.Field(i).Type, word, maxAlign)
				if fa > align {
					align = fa
				}
				if fa > 1 {
					offset = (offset + fa - 1) &^ (fa - 1)
				}
				offset += fs
			}
			if align > 1 {
				offset = (offset + align - 1) &^ (align - 1)
			}
			return offset, align
		default:
			t.Fatalf("unsupported kind %v in %v", typ.Kind(), typ)
			return 0, 1
		}
	}

	computeLayout := func(fields []fieldSpec, word, maxAlign uintptr) (uintptr, map[string]uintptr) {
		var offset uintptr
		var align uintptr = 1
		offsets := make(map[string]uintptr, len(fields))
		for _, f := range fields {
			fs, fa := sizeAlign(f.typ, word, maxAlign)
			if fa > align {
				align = fa
			}
			if fa > 1 {
				offset = (offset + fa - 1) &^ (fa - 1)
			}
			offsets[f.name] = offset
			offset += fs
		}
		if align > 1 {
			offset = (offset + align - 1) &^ (align - 1)
		}
		return offset, offsets
	}

	actualType := reflect.TypeOf(ShardResponse{})
	var legacyFields []fieldSpec
	var fields32, fields64 []fieldSpec
	for i := 0; i < actualType.NumField(); i++ {
		f := actualType.Field(i)
		switch f.Name {
		case "observedA":
			fields32 = append(fields32, fieldSpec{f.Name, reflect.TypeOf(false)})
			fields64 = append(fields64, fieldSpec{f.Name, reflect.TypeOf(uint32(0))})
		case "observedB":
			fields32 = append(fields32, fieldSpec{f.Name, reflect.TypeOf(struct{}{})})
			fields64 = append(fields64, fieldSpec{f.Name, reflect.TypeOf(uint32(0))})
		case "observedC":
			fields32 = append(fields32, fieldSpec{f.Name, reflect.TypeOf(struct{}{})})
			fields64 = append(fields64, fieldSpec{f.Name, reflect.TypeOf(int32(0))})
		default:
			spec := fieldSpec{f.Name, f.Type}
			legacyFields = append(legacyFields, spec)
			fields32 = append(fields32, spec)
			fields64 = append(fields64, spec)
		}
	}

	for _, tc := range []struct {
		name     string
		word     uintptr
		maxAlign uintptr
		fields   []fieldSpec
	}{
		{name: "32bit-386", word: 4, maxAlign: 4, fields: fields32},
		{name: "64bit-amd64-arm64", word: 8, maxAlign: 8, fields: fields64},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wantSize, wantOffsets := computeLayout(legacyFields, tc.word, tc.maxAlign)
			gotSize, gotOffsets := computeLayout(tc.fields, tc.word, tc.maxAlign)
			if gotSize != wantSize {
				t.Fatalf("%s ShardResponse size = %d, want legacy %d", tc.name, gotSize, wantSize)
			}
			for _, lf := range legacyFields {
				if gotOffsets[lf.name] != wantOffsets[lf.name] {
					t.Fatalf("%s field %s offset = %d, want legacy %d", tc.name, lf.name, gotOffsets[lf.name], wantOffsets[lf.name])
				}
			}
			// Cross-check our ABI calculator against the host architecture's actual layout.
			if unsafe.Sizeof(uintptr(0)) == tc.word {
				if gotSize != actualType.Size() {
					t.Fatalf("ABI model size = %d, host actual = %d", gotSize, actualType.Size())
				}
				for _, lf := range legacyFields {
					hostField, _ := actualType.FieldByName(lf.name)
					if gotOffsets[lf.name] != hostField.Offset {
						t.Fatalf("ABI model field %s offset = %d, host actual = %d", lf.name, gotOffsets[lf.name], hostField.Offset)
					}
				}
			}
		})
	}

	// Verify ObservedTimestamp round-trip, overwrite, clear, and nil safety.
	var nilResp *ShardResponse
	if !nilResp.ObservedTimestamp().IsEmpty() {
		t.Fatal("nil ShardResponse returned non-empty ObservedTimestamp")
	}
	nilResp.SetObservedTimestamp(hlc.Timestamp{WallTime: 1, Logical: 1})

	resp := CompletionResponse(1)
	if !resp.ObservedTimestamp().IsEmpty() {
		t.Fatalf("fresh response ObservedTimestamp = %v, want empty", resp.ObservedTimestamp())
	}
	ts1 := hlc.Timestamp{WallTime: 1_700_000_000_123_456_789, Logical: 42}
	resp.SetObservedTimestamp(ts1)
	if got := resp.ObservedTimestamp(); !got.Equal(ts1) {
		t.Fatalf("ObservedTimestamp = %v, want %v", got, ts1)
	}
	ts2 := hlc.Timestamp{WallTime: -1, Logical: -7}
	resp.SetObservedTimestamp(ts2)
	if got := resp.ObservedTimestamp(); !got.Equal(ts2) {
		t.Fatalf("overwritten ObservedTimestamp = %v, want %v", got, ts2)
	}
	resp.SetObservedTimestamp(hlc.Timestamp{})
	if got := resp.ObservedTimestamp(); !got.IsEmpty() {
		t.Fatalf("cleared ObservedTimestamp = %v, want empty", got)
	}
}
