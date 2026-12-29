package query

import (
	"fmt"
	"math"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"
)

func (l *statementLateral) bindArguments(rootArgs []any, base int) error {
	if l == nil || len(l.args) < l.params {
		return fmt.Errorf("query: invalid prepared LATERAL argument state")
	}
	if base < 0 || base+l.params > len(rootArgs) {
		return fmt.Errorf("query: invalid LATERAL placeholder range")
	}
	copy(l.args[:l.params], rootArgs[base:base+l.params])
	return nil
}

func (l *statementLateral) bind(
	left *relationSpool,
	row int,
	parent *Exec,
	frame *statementFrame,
	cancel *CancelFlag,
) error {
	if l == nil || len(l.bindings) != len(l.slots) ||
		len(l.values) != len(l.bindings) ||
		len(l.argUse) != len(l.bindings) ||
		len(l.inherited) != len(l.bindings) {
		return fmt.Errorf("query: invalid prepared LATERAL binding state")
	}
	l.bindingReady = false
	for i := range l.bindings {
		slot := &l.slots[i]
		var value scalar
		var err error
		if l.inherited[i].apply != nil {
			if parent == nil {
				return fmt.Errorf("query: inherited LATERAL binding has no parent execution")
			}
			value, err = parent.Workspace.correlationScalar(l.inherited[i].binding)
		} else {
			value, err = l.bindingScalar(
				left, row, l.bindings[i], slot, frame, cancel,
			)
		}
		if err != nil {
			return err
		}
		slot.value = value
		l.values[i] = value
		if l.argUse[i] {
			argVal, err := slot.argument(value, i, l.spec.Bindings[i].Pos)
			if err != nil {
				return err
			}
			if i < len(l.argParamIdx) && l.argParamIdx[i] >= 0 && l.argParamIdx[i] < len(l.args) {
				l.args[l.argParamIdx[i]] = argVal
			}
		}
	}
	l.bindingReady = true
	return nil
}

func (l *statementLateral) bindingScalar(
	left *relationSpool,
	row int,
	path relationJoinPath,
	slot *lateralBindingSlot,
	frame *statementFrame,
	cancel *CancelFlag,
) (scalar, error) {
	if left == nil || path.column < 0 || path.column >= len(left.columns) ||
		row < 0 || row >= left.rows {
		return scalar{kind: kindNull}, nil
	}
	root := left.scalarAt(path.column, row)
	if path.root {
		return root, cancel.err()
	}
	raw := root.raw
	if len(raw) == 0 {
		return scalar{kind: kindNull}, nil
	}
	resolved, ok, err := path.suffix.GetRawTrusted(raw)
	if err != nil || !ok {
		return scalar{kind: kindNull}, err
	}
	if resolved.Kind() != document.String {
		slot.lookup = slot.lookup[:0]
		return classifyRawInto(resolved, &slot.lookup), cancel.err()
	}
	if content, clean := resolved.StringBytes(); clean {
		return scalar{
			kind: kindString, sval: byteview.String(content), raw: resolved.Bytes(),
		}, cancel.err()
	}
	bytes, err := lateralDecodedJSONStringBytes(resolved.Bytes(), cancel)
	if err != nil {
		return scalar{}, err
	}
	if err := l.reserveBinding(frame, bytes); err != nil {
		return scalar{}, err
	}
	if cap(slot.lookup) < bytes {
		slot.lookup = make([]byte, 0, bytes)
	} else {
		slot.lookup = slot.lookup[:0]
	}
	decoded, err := lateralAppendDecodedJSONString(
		slot.lookup, resolved.Bytes(), cancel,
	)
	if err != nil {
		return scalar{}, err
	}
	if len(decoded) != bytes {
		return scalar{}, fmt.Errorf(
			"query: captured JSON string changed between sizing and binding",
		)
	}
	slot.lookup = decoded
	return scalar{
		kind: kindString, sval: byteview.String(decoded), raw: resolved.Bytes(),
	}, nil
}

func lateralDecodeJSONString(dst, raw []byte, emit bool, cancel *CancelFlag) ([]byte, int, error) {
	if !emit && (len(raw) < 2 || raw[0] != '"' || raw[len(raw)-1] != '"') {
		return dst, 0, fmt.Errorf("query: invalid captured JSON string")
	}
	n := 0
	for i := 1; i < len(raw)-1; {
		if err := cancel.checkpoint(i); err != nil {
			return dst, n, err
		}
		if raw[i] != '\\' {
			if emit {
				dst = append(dst, raw[i])
			} else {
				n++
			}
			i++
			continue
		}
		if !emit && i+1 >= len(raw)-1 {
			return dst, n, fmt.Errorf("query: truncated captured JSON string escape")
		}
		var b byte
		switch raw[i+1] {
		case '"', '\\', '/':
			b, i = raw[i+1], i+2
		case 'b':
			b, i = '\b', i+2
		case 'f':
			b, i = '\f', i+2
		case 'n':
			b, i = '\n', i+2
		case 'r':
			b, i = '\r', i+2
		case 't':
			b, i = '\t', i+2
		case 'u':
			first, ok := lateralHexRune(raw, i+2)
			if !ok {
				return dst, n, fmt.Errorf("query: invalid captured JSON unicode escape")
			}
			r := rune(first)
			i += 6
			if utf16.IsSurrogate(r) {
				if !emit && (r < 0xD800 || r > 0xDBFF || i+6 > len(raw)-1 || raw[i] != '\\' || raw[i+1] != 'u') {
					return dst, n, fmt.Errorf("query: invalid captured JSON surrogate pair")
				}
				second, ok := lateralHexRune(raw, i+2)
				if !ok || (!emit && (second < 0xDC00 || second > 0xDFFF)) {
					return dst, n, fmt.Errorf("query: invalid captured JSON surrogate pair")
				}
				r = utf16.DecodeRune(r, rune(second))
				i += 6
			}
			if emit {
				dst = utf8.AppendRune(dst, r)
			} else {
				width := utf8.RuneLen(r)
				if width < 0 || n > math.MaxInt-width {
					return dst, n, fmt.Errorf("query: captured JSON string size overflows int")
				}
				n += width
			}
			continue
		default:
			return dst, n, fmt.Errorf("query: invalid captured JSON string escape")
		}
		if emit {
			dst = append(dst, b)
		} else {
			n++
		}
	}
	return dst, n, cancel.err()
}

func lateralDecodedJSONStringBytes(raw []byte, cancel *CancelFlag) (int, error) {
	_, n, err := lateralDecodeJSONString(nil, raw, false, cancel)
	return n, err
}

func lateralAppendDecodedJSONString(dst, raw []byte, cancel *CancelFlag) ([]byte, error) {
	out, _, err := lateralDecodeJSONString(dst, raw, true, cancel)
	return out, err
}

func lateralHexRune(raw []byte, start int) (uint16, bool) {
	if start < 0 || start+4 > len(raw) {
		return 0, false
	}
	var value uint16
	for _, b := range raw[start : start+4] {
		value <<= 4
		switch {
		case b >= '0' && b <= '9':
			value |= uint16(b - '0')
		case b >= 'a' && b <= 'f':
			value |= uint16(b-'a') + 10
		case b >= 'A' && b <= 'F':
			value |= uint16(b-'A') + 10
		default:
			return 0, false
		}
	}
	return value, true
}

func (l *statementLateral) reserveBinding(frame *statementFrame, bytes int) error {
	if bytes <= 0 {
		return nil
	}
	if err := frame.intermediate.reserve("LATERAL parameter tuple", int64(bytes)); err != nil {
		return err
	}
	l.bindingActive = saturatedBytes(l.bindingActive, int64(bytes))
	return nil
}

func (l *statementLateral) releaseBinding(frame *statementFrame) {
	if l == nil || frame == nil {
		return
	}
	frame.intermediate.release(l.bindingActive)
	l.bindingActive = 0
	l.bindingReady = false
	clear(l.values)
	for i := range l.slots {
		l.slots[i].value = scalar{}
	}
}

func (s *lateralBindingSlot) argument(value scalar, binding, pos int) (any, error) {
	switch value.kind {
	case kindNull:
		return nil, nil
	case kindBool:
		s.b = value.bval
		return &s.b, nil
	case kindNumber:
		s.n = Number(byteview.String(value.num))
		return &s.n, nil
	case kindString:
		s.s = value.sval
		return &s.s, nil
	default:
		return nil, &LateralBindingValueError{
			Binding: binding, Pos: pos, Kind: cellFromScalar(value).Kind(),
		}
	}
}
