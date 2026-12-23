// Package manifestwire supports generated append-only bootstrap encoders.
package manifestwire

import (
	"strconv"

	"github.com/thesyncim/vibejson"
)

// Bootstrap writes many distinct short-lived manifests once per invocation.
// Keep the usual decoder for recovery, but avoid building an encoder graph
// for every manifest on a cold start.
type Writer struct {
	data []byte
	err  error
}

func NewWriter(capacity int) Writer { return Writer{data: make([]byte, 0, capacity)} }

// Reset clears written bytes and error state while retaining backing capacity
// so callers can reuse a Writer with 0 allocations.
func (w *Writer) Reset() {
	w.data = w.data[:0]
	w.err = nil
}

func (w *Writer) Raw(s string)      { w.data = append(w.data, s...) }
func (w *Writer) Str(key, s string) { w.Key(key); w.data = vibejson.AppendStringHTML(w.data, s) }
func (w *Writer) Number(key string, n uint64) {
	w.Key(key)
	w.data = strconv.AppendUint(w.data, n, 10)
}
func (w *Writer) Integer(key string, n int64) { w.Key(key); w.data = strconv.AppendInt(w.data, n, 10) }
func (w *Writer) Boolean(key string, b bool)  { w.Key(key); w.data = strconv.AppendBool(w.data, b) }
func String(w *Writer, s *string)             { w.data = vibejson.AppendStringHTML(w.data, *s) }
func Byte(w *Writer, n *byte)                 { w.data = strconv.AppendUint(w.data, uint64(*n), 10) }
func Uint64(w *Writer, n *uint64)             { w.data = strconv.AppendUint(w.data, *n, 10) }
func List[T any](w *Writer, key string, values []T, emit func(*Writer, *T)) {
	w.Key(key)
	if values == nil {
		w.Raw("null")
		return
	}
	w.Raw("[")
	for i := range values {
		if i != 0 {
			w.Raw(",")
		}
		emit(w, &values[i])
	}
	w.Raw("]")
}
func (w *Writer) Key(s string) {
	if w.data[len(w.data)-1] != '{' {
		w.data = append(w.data, ',')
	}
	w.Raw(s)
}

func External[T any](w *Writer, x *T) {
	if w.err != nil {
		return
	}
	var raw []byte
	if m, ok := any(x).(interface{ MarshalJSON() ([]byte, error) }); ok {
		raw, w.err = m.MarshalJSON()
	} else {
		raw, w.err = vibejson.Marshal(x)
	}
	w.data = append(w.data, raw...)
}

func (w *Writer) Bytes() ([]byte, error) {
	if w.err != nil {
		return nil, w.err
	}
	return w.data, nil
}
