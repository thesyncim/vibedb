package colwire

import (
	"bytes"
	"github.com/thesyncim/vibedb/internal/fastconv"
	"math/bits"
	"slices"
	"strconv"

	"github.com/thesyncim/vibedb/internal/jsonb"
)

// JSONColumn is the decoded object and array values of one column or key:
// a shape per object and a typed column per key. In a stream it also holds
// the keys and shapes later batches refer to.
type JSONColumn struct {
	n      int
	text   Strings // the values as JSON text, when the batch keeps that
	ids    []int64
	keys   [][]byte
	below  []*JSONColumn // key -> node of its values
	shapes []objectShape
	held   struct{ keys, shapes int } // entries later batches may name

	used  []int64 // shapes of this batch
	colOf []int32 // key -> index in cols, valid while mark is stamp
	mark  []int32
	stamp int32
	live  int // columns of this batch
	cols  []View
	names []int32 // column -> key

	lens []int64
	elem *View

	id, arr int // render position
}

// objectShape is one key list. Its keys are named by catalog number.
type objectShape struct {
	keys  []int32
	style uint8
	frags []byte  // `{"a":` `,"b":` ... for every key
	ends  []int32 // fragment ends
	cols  []int32 // this batch's column per key
}

func (j *JSONColumn) release() {
	for i := range j.cols[:cap(j.cols)] {
		c := &j.cols[:cap(j.cols)][i]
		c.json = nil
		c.release()
	}
	for _, b := range j.below[:cap(j.below)] {
		if b != nil {
			b.release()
		}
	}
	if j.elem != nil {
		j.elem.release()
	}
	j.ids, j.used, j.lens, j.text = nil, nil, nil, Strings{}
	j.n, j.live = 0, 0
}

// truncate drops the entries only the last batch used. Their buffers stay in
// place for the next ones.
func (j *JSONColumn) truncate(keys, shapes int) {
	j.keys, j.below, j.shapes = j.keys[:keys], j.below[:keys], j.shapes[:shapes]
}

// addKey copies key: kept ones outlive the batch bytes.
func (j *JSONColumn) addKey(key []byte) {
	i := len(j.keys)
	if i < cap(j.keys) {
		j.keys = j.keys[:i+1]
	} else {
		j.keys = append(j.keys, nil)
	}
	j.keys[i] = append(j.keys[i][:0], key...)
	if i < cap(j.below) {
		j.below = j.below[:i+1]
	} else {
		j.below = append(j.below, nil)
	}
}

func (j *JSONColumn) addShape() *objectShape {
	i := len(j.shapes)
	if i < cap(j.shapes) {
		j.shapes = j.shapes[:i+1]
	} else {
		j.shapes = append(j.shapes, objectShape{})
	}
	s := &j.shapes[i]
	*s = objectShape{keys: s.keys[:0], frags: s.frags[:0], ends: s.ends[:0], cols: s.cols[:0]}
	return s
}

func (d *Decoder) readNode(r *reader, v *View, n, depth int) error {
	if depth >= maxShredDepth {
		return ErrCorrupt
	}
	if v.json == nil {
		v.json = &JSONColumn{}
	}
	j := v.json
	j.n = n
	j.text = Strings{}
	switch r.u8() {
	case nodeText:
		if depth != 0 {
			return ErrCorrupt
		}
		if err := d.readVarlen(r, &j.text, n); err != nil {
			return err
		}
		for i := range n {
			if c := j.text.At(i)[0]; c != '{' && c != '[' {
				return ErrCorrupt
			}
		}
		return nil
	case nodeFresh:
		j.held.keys, j.held.shapes = 0, 0
	case nodeExtends:
		if r.uvarint() != uint64(j.held.keys) || r.uvarint() != uint64(j.held.shapes) {
			return ErrCorrupt
		}
	default:
		return ErrCorrupt
	}
	j.truncate(j.held.keys, j.held.shapes)

	kept, batch := r.uvarint(), r.uvarint()
	if left := uint64(len(r.b) - r.off); r.bad || kept > left || batch > left {
		return ErrCorrupt
	}
	for i := uint64(0); i < kept+batch; i++ {
		l := r.uvarint()
		if r.bad || l > uint64(len(r.b)-r.off) {
			return ErrCorrupt
		}
		key := r.bytes(int(l))
		if r.bad || !plainContent(key) {
			return ErrCorrupt
		}
		j.addKey(key)
	}
	j.held.keys += int(kept)

	kept, batch = r.uvarint(), r.uvarint()
	if left := uint64(len(r.b) - r.off); r.bad || kept > left || batch > left {
		return ErrCorrupt
	}
	for i := uint64(0); i < kept+batch; i++ {
		limit := len(j.keys)
		if i < kept {
			limit = j.held.keys
		}
		if !j.readShape(r, limit) || !d.spend(r, len(j.shapes[len(j.shapes)-1].frags)) {
			return ErrCorrupt
		}
	}
	j.held.shapes += int(kept)

	nused := r.uvarint()
	if r.bad || nused > uint64(len(j.shapes)) || nused > uint64(n) {
		return ErrCorrupt
	}
	j.used = nil
	if nused != 0 {
		if j.used = d.readVec(r, int(nused)); r.bad {
			return ErrCorrupt
		}
	}
	if j.ids = d.readVec(r, n); r.bad {
		return ErrCorrupt
	}
	// Count rows per shape, then per column.
	counts := d.takeInts(r, int(nused)+2)
	if r.bad {
		return ErrCorrupt
	}
	clear(counts)
	for _, id := range j.ids {
		if uint64(id) >= uint64(len(counts)) {
			return ErrCorrupt
		}
		counts[id]++
	}
	j.stamp++
	for len(j.colOf) < len(j.keys) {
		j.colOf = append(j.colOf, 0)
		j.mark = append(j.mark, 0)
	}
	j.names = j.names[:0]
	for u, id := range j.used {
		if uint64(id) >= uint64(len(j.shapes)) || counts[u+2] == 0 {
			return ErrCorrupt
		}
		s := &j.shapes[id]
		s.cols = s.cols[:0]
		for _, k := range s.keys {
			if j.mark[k] != j.stamp {
				j.mark[k] = j.stamp
				j.colOf[k] = int32(len(j.names))
				j.names = append(j.names, k)
			}
			s.cols = append(s.cols, j.colOf[k])
		}
	}
	j.live = len(j.names)
	if cap(j.cols) < j.live {
		next := make([]View, max(j.live, 2*cap(j.cols)))
		copy(next, j.cols[:cap(j.cols)])
		j.cols = next
	}
	j.cols = j.cols[:j.live]
	for i := range j.cols {
		j.cols[i].json = j.below[j.names[i]]
		j.cols[i].reset(0)
	}
	for u, id := range j.used {
		for _, c := range j.shapes[id].cols {
			j.cols[c].rows += int(counts[u+2])
		}
	}
	for i := range j.cols {
		if err := d.decodeColumn(r, &j.cols[i], depth+1); err != nil {
			return err
		}
		j.below[j.names[i]] = j.cols[i].json
	}
	j.lens = nil
	if arrays := int(counts[0] + counts[1]); arrays != 0 {
		if j.lens = d.readVec(r, arrays); r.bad {
			return ErrCorrupt
		}
		total := int64(0)
		for _, l := range j.lens {
			if l < 0 || l > int64(maxInt/64)-total {
				return ErrCorrupt
			}
			total += l
		}
		if j.elem == nil {
			j.elem = &View{}
		}
		j.elem.reset(int(total))
		if total != 0 {
			return d.decodeColumn(r, j.elem, depth+1)
		}
	}
	return nil
}

// plainContent reports whether b can stand between quotes unescaped.
func plainContent(b []byte) bool {
	if len(b) >= 16 {
		return FindJSONEscape(b) < 0
	}
	for _, c := range b {
		if c == '"' || c == '\\' || c < 0x20 {
			return false
		}
	}
	return true
}

func (j *JSONColumn) readShape(r *reader, limit int) bool {
	head := r.uvarint()
	count := head >> 2
	if r.bad || count > uint64(limit) {
		return false
	}
	s := j.addShape()
	s.style = uint8(head & 1)
	if head&2 != 0 {
		set := r.bytes((len(j.keys) + 7) / 8) // every key of the batch, kept or not
		if r.bad {
			return false
		}
		for i, b := range set {
			for ; b != 0; b &= b - 1 {
				k := i<<3 + trailing(b)
				if k >= limit {
					return false
				}
				s.keys = append(s.keys, int32(k))
			}
		}
		if uint64(len(s.keys)) != count {
			return false
		}
	} else {
		if count > uint64(len(r.b)-r.off) {
			return false
		}
		prev := int64(-1)
		for range count {
			k := prev + 1 + unzigzag(r.uvarint())
			if r.bad || k < 0 || k >= int64(limit) {
				return false
			}
			s.keys = append(s.keys, int32(k))
			prev = k
		}
		// A repeated key has no single column.
		j.stamp++
		for len(j.mark) < len(j.keys) {
			j.mark = append(j.mark, 0)
			j.colOf = append(j.colOf, 0)
		}
		for _, k := range s.keys {
			if j.mark[k] == j.stamp {
				return false
			}
			j.mark[k] = j.stamp
		}
	}
	for i, k := range s.keys {
		if i == 0 {
			s.frags = append(s.frags, '{')
		} else {
			s.frags = append(s.frags, ',')
			if s.style == styleSpaced {
				s.frags = append(s.frags, ' ')
			}
		}
		s.frags = append(s.frags, '"')
		s.frags = append(s.frags, j.keys[k]...)
		s.frags = append(s.frags, '"', ':')
		if s.style == styleSpaced {
			s.frags = append(s.frags, ' ')
		}
		s.ends = append(s.ends, int32(len(s.frags)))
	}
	return true
}

func trailing(b byte) int { return bits.TrailingZeros8(b) }

// Len reports the number of object and array values.
func (j *JSONColumn) Len() int { return j.n }

// Text returns the values as JSON text and true when the batch carries them
// unshredded, which it does when that is no larger.
func (j *JSONColumn) Text() (*Strings, bool) { return &j.text, j.text.n != 0 }

// --- rendering ---------------------------------------------------------------

func (v *View) rewind() {
	v.at = [kindCount]int{}
	v.next, v.seen = 0, 0
	v.render = v.renderMode()
	if v.counts[kindJSON] == 0 {
		return
	}
	j := v.json
	j.id, j.arr = 0, 0
	if j.text.n != 0 {
		return
	}
	for i := range j.cols {
		j.cols[i].rewind()
	}
	if j.lens != nil {
		j.elem.rewind()
	}
}

// How appendNext finds a value.
const (
	renderAny = iota // the row's kind decides
	renderBool
	renderInt // the others: every row holds one value of the kind
	renderDecimal
	renderPlain // strings back to back
	renderDict
	renderFixed // strings of one width
	renderJSON
)

func (v *View) renderMode() uint8 {
	if v.allNull || v.bitmap != nil || v.kinds != nil || v.mask == 0 {
		return renderAny
	}
	switch trailing(v.mask) {
	case kindBool:
		return renderBool
	case kindInt:
		return renderInt
	case kindDecimal:
		return renderDecimal
	case kindString:
		switch {
		case v.strs.stride != 0:
			return renderFixed
		case v.strs.codes != nil:
			return renderDict
		}
		return renderPlain
	case kindJSON:
		return renderJSON
	}
	return renderAny
}

// appendNext renders the value of the next row as JSON. Containers stop once
// dst is longer than limit; the caller must then drop the result.
func (v *View) appendNext(dst []byte, limit int) []byte {
	row := v.next
	v.next++
	switch v.render {
	case renderBool:
		if v.bools[row] != 0 {
			return append(dst, "true"...)
		}
		return append(dst, "false"...)
	case renderInt:
		return appendInt(dst, v.ints[row])
	case renderDecimal:
		return appendDecimal(dst, v.mantissas[row], int(v.scales[row]))
	case renderFixed:
		start := row * v.strs.stride
		return appendShort(dst, v.strs.data, start, start+v.strs.stride+1)
	case renderDict:
		row = int(v.strs.codes[row])
		fallthrough
	case renderPlain:
		start := 0
		if row > 0 {
			start = int(v.strs.ends[row-1])
		}
		return appendShort(dst, v.strs.data, start, int(v.strs.ends[row])+1)
	case renderJSON:
		return v.json.appendNext(dst, limit)
	}
	return v.appendAny(dst, row, limit)
}

// appendShort appends src[start:end], up to 32 bytes as two words of 16.
func appendShort(dst, src []byte, start, end int) []byte {
	n, at := end-start, len(dst)
	if n <= 32 && start+32 <= len(src) && at+32 <= cap(dst) {
		to := (*[32]byte)(dst[at : at+32])
		*to = *(*[32]byte)(src[start:])
		return dst[:at+n]
	}
	return append(dst, src[start:end]...)
}

// appendInt appends v in decimal.
func appendInt(dst []byte, v int64) []byte {
	u := uint64(v)
	if v < 0 {
		dst = append(dst, '-')
		u = -u
	}
	return appendDigits(dst, u, decimalDigits(u))
}

// appendDigits appends the last n decimal digits of u.
func appendDigits(dst []byte, u uint64, n int) []byte {
	at := len(dst)
	if cap(dst)-at < n {
		dst = slices.Grow(dst, n)
	}
	dst = dst[:at+n]
	to := dst[at:]
	for len(to) >= 2 {
		pair := u % 100 * 2
		u /= 100
		to[len(to)-2], to[len(to)-1] = fastconv.DigitPairs[pair], fastconv.DigitPairs[pair+1]
		to = to[:len(to)-2]
	}
	if len(to) != 0 {
		to[0] = byte('0' + u%10)
	}
	return dst
}

func (v *View) appendAny(dst []byte, row, limit int) []byte {
	if v.allNull || (v.bitmap != nil && v.bitmap[row>>3]>>(uint(row)&7)&1 != 0) {
		return append(dst, "null"...)
	}
	k := 0
	if v.kinds != nil {
		k = int(v.kinds[v.seen])
		v.seen++
	} else {
		k = trailing(v.mask)
	}
	i := v.at[k]
	v.at[k]++
	switch k {
	case kindBool:
		if v.bools[i] != 0 {
			return append(dst, "true"...)
		}
		return append(dst, "false"...)
	case kindInt:
		return appendInt(dst, v.ints[i])
	case kindDecimal:
		return appendDecimal(dst, v.mantissas[i], int(v.scales[i]))
	case kindString:
		return append(dst, v.strs.quoted(i)...)
	case kindSpelled:
		return append(dst, v.spelled.At(i)...)
	}
	return v.json.appendNext(dst, limit)
}

// quoted returns string i with its quotes.
func (s *Strings) quoted(i int) []byte {
	if s.stride != 0 {
		start := i * s.stride
		return s.data[start : start+s.stride+1]
	}
	if s.codes != nil {
		i = int(s.codes[i])
	}
	start := 0
	if i > 0 {
		start = int(s.ends[i-1])
	}
	return s.data[start : s.ends[i]+1]
}

func (j *JSONColumn) appendNext(dst []byte, limit int) []byte {
	if j.text.n != 0 {
		j.id++
		return append(dst, j.text.At(j.id-1)...)
	}
	id := j.ids[j.id]
	j.id++
	if id < 2 {
		n := j.lens[j.arr]
		j.arr++
		dst = append(dst, '[')
		for i := int64(0); i < n && len(dst) <= limit; i++ {
			if i != 0 {
				dst = append(dst, ',')
				if id == styleSpaced {
					dst = append(dst, ' ')
				}
			}
			dst = j.elem.appendNext(dst, limit)
		}
		return append(dst, ']')
	}
	s := &j.shapes[j.used[id-2]]
	if len(s.keys) == 0 {
		return append(dst, '{', '}')
	}
	at := int32(0)
	for i, end := range s.ends {
		if len(dst) > limit {
			break
		}
		dst = appendShort(dst, s.frags, int(at), int(end))
		at = end
		dst = j.cols[s.cols[i]].appendNext(dst, limit)
	}
	return append(dst, '}')
}

// --- paths --------------------------------------------------------------------

// Located is the result of a path over a column: value i is row At[i] of
// View and belongs to batch row Rows[i]. Rows ascend. Rows without the path
// are absent, which SQL reads as NULL.
type Located struct {
	View *View
	Rows []int32
	At   []int32

	none View // stands in where the batch has no such values
}

// Locate starts a path at column i: every row at itself. It reuses l.
func (d *Decoder) Locate(i int, l *Located) {
	v := &d.cols[i]
	l.View = v
	n := v.rows
	rows := slices.Grow(l.Rows[:0], n)[:n]
	at := slices.Grow(l.At[:0], n)[:n]
	for r := range n {
		rows[r] = int32(r)
		at[r] = int32(r)
	}
	l.Rows, l.At = rows, at
}

// Field moves l from objects to their value under key, dropping rows that
// are not objects or lack it. It reports false when the batch keeps such
// values as text, which the caller must evaluate; l is then unspecified.
func (l *Located) Field(key []byte) bool { return l.step(key, 0) }

// Index moves l from arrays to their element at index, which counts from the
// end when negative.
func (l *Located) Index(index int) bool { return l.step(nil, index) }

func (l *Located) step(key []byte, index int) bool {
	v := l.View
	if v.counts[kindSpelled] != 0 && v.hasSpelledContainer() {
		return false
	}
	if v.counts[kindJSON] == 0 {
		l.Rows, l.At = l.Rows[:0], l.At[:0]
		return true
	}
	j := v.json
	if j.text.n != 0 {
		return false
	}
	col := int32(-1)
	if key != nil {
		for i, k := range j.names {
			if bytes.Equal(j.keys[k], key) {
				col = int32(i)
			}
		}
		if col < 0 {
			l.Rows, l.At = l.Rows[:0], l.At[:0]
			return true
		}
		// Every row is an object with the key: positions do not move.
		if v.bitmap == nil && v.kinds == nil && j.cols[col].rows == v.rows {
			l.View = &j.cols[col]
			return true
		}
	}
	// Walk the column once, tracking the position of each value in its kind,
	// its shape, and the child.
	out := 0
	row, seen, id := int32(0), 0, 0
	child, arrays := int32(0), 0
	want := 0
	for want < len(l.At) {
		isNull := v.bitmap != nil && v.bitmap[row>>3]>>(uint(row)&7)&1 != 0
		isJSON := !isNull
		if !isNull && v.kinds != nil {
			isJSON = v.kinds[seen] == kindJSON
			seen++
		}
		hit := l.At[want] == row
		row++
		if !isJSON {
			if hit {
				want++
			}
			continue
		}
		shape := j.ids[id]
		id++
		if key != nil {
			if shape >= 2 && j.shapes[j.used[shape-2]].has(col) {
				if hit {
					l.Rows[out], l.At[out] = l.Rows[want], child
					out++
				}
				child++
			}
		} else if shape < 2 {
			n := int(j.lens[arrays])
			arrays++
			at := index
			if at < 0 {
				at += n
			}
			if hit && at >= 0 && at < n {
				l.Rows[out], l.At[out] = l.Rows[want], child+int32(at)
				out++
			}
			child += int32(n)
		}
		if hit {
			want++
		}
	}
	l.Rows, l.At = l.Rows[:out], l.At[:out]
	if key != nil {
		l.View = &j.cols[col]
	} else if l.View = j.elem; out == 0 {
		l.View = &l.none
	}
	return true
}

func (s *objectShape) has(col int32) bool {
	for _, c := range s.cols {
		if c == col {
			return true
		}
	}
	return false
}

func (v *View) hasSpelledContainer() bool {
	for i := range v.spelled.n {
		if c := v.spelled.At(i)[0]; c == '{' || c == '[' {
			return true
		}
	}
	return false
}

// SelectTextEqual appends to sel the rows whose value, read as ->> reads it,
// is want. Null values never match. Integers compare as integers and
// dictionary strings as codes; no value is rendered or parsed. ok is false
// when a value is an object, array or spelled number, whose text the caller
// must render.
func (l *Located) SelectTextEqual(sel []int32, want []byte) (_ []int32, ok bool) {
	v := l.View
	if v.counts[kindJSON] != 0 {
		return sel, false
	}
	if v.allNull || len(l.At) == 0 {
		return sel, true
	}
	isInt, isDec, isBool := false, false, false
	var wantInt, wantM int64
	wantScale, wantBool := 0, int64(0)
	if v.counts[kindInt] != 0 || v.counts[kindDecimal] != 0 {
		if len(want) != 0 && len(want) <= 19 {
			if v.counts[kindInt] != 0 {
				wantInt, isInt = parseInt(want)
			}
			if !isInt && v.counts[kindDecimal] != 0 {
				wantM, wantScale, isDec = parseDecimal(want)
			}
		} else if len(want) == 20 && v.counts[kindInt] != 0 {
			n, err := strconv.ParseInt(string(want), 10, 64)
			wantInt, isInt = n, err == nil && canonicalInt(want, n)
		}
	}
	if v.counts[kindBool] != 0 {
		switch string(want) {
		case "true":
			isBool, wantBool = true, 1
		case "false":
			isBool = true
		}
	}
	code := int64(-1)
	if v.strs.codes != nil {
		data := v.strs.data
		ends := v.strs.ends
		start := 1
		for i, end := range ends {
			if bytes.Equal(data[start:end], want) {
				code = int64(i)
				break
			}
			start = int(end) + 1
		}
	}
	// One kind and no null: a loop over one vector.
	if v.bitmap == nil && v.kinds == nil {
		switch trailing(v.mask) {
		case kindInt:
			if isInt {
				return selectEqual(sel, l, v.ints, wantInt), true
			}
			return sel, true
		case kindBool:
			if isBool {
				return selectEqual(sel, l, v.bools, wantBool), true
			}
			return sel, true
		case kindString:
			if v.strs.codes != nil {
				if code >= 0 {
					return selectEqual(sel, l, v.strs.codes, code), true
				}
				return sel, true
			}
			if v.strs.stride != 0 && len(want) != v.strs.stride-1 {
				return sel, true
			}
			for i, at := range l.At {
				if bytes.Equal(v.strs.At(int(at)), want) {
					sel = append(sel, l.Rows[i])
				}
			}
			return sel, true
		}
	}
	var at [kindCount]int
	row, seen := int32(0), 0
	for i := 0; i < len(l.At); row++ {
		if v.bitmap == nil && v.kinds != nil {
			// Sparse positions, such as one element per array: count the
			// kinds in between.
			for _, k := range v.kinds[row:l.At[i]] {
				at[k]++
			}
			row = l.At[i]
			seen = int(row)
		}
		hit := l.At[i] == row
		if hit {
			i++
		}
		if v.bitmap != nil && v.bitmap[row>>3]>>(uint(row)&7)&1 != 0 {
			continue
		}
		k := trailing(v.mask)
		if v.kinds != nil {
			k = int(v.kinds[seen])
			seen++
		}
		p := at[k]
		at[k]++
		if !hit {
			continue
		}
		equal := false
		switch k {
		case kindInt:
			equal = isInt && v.ints[p] == wantInt
		case kindBool:
			equal = isBool && v.bools[p] == wantBool
		case kindDecimal:
			equal = isDec && v.mantissas[p] == wantM && v.scales[p] == int64(wantScale)
		case kindString:
			equal = bytes.Equal(v.strs.At(p), want)
		case kindSpelled:
			raw := v.spelled.At(p)
			if raw[0] != '"' {
				return sel, false
			}
			val, err := jsonb.Encode(nil, raw)
			if err != nil {
				return sel, false
			}
			s, _ := jsonb.Value(val).Str()
			equal = bytes.Equal(s, want)
		}
		if equal {
			sel = append(sel, l.Rows[i-1])
		}
	}
	return sel, true
}

func selectEqual(sel []int32, l *Located, vals []int64, want int64) []int32 {
	if len(l.At) == len(vals) {
		rows := l.Rows[:len(vals)]
		for i, x := range vals {
			if x == want {
				sel = append(sel, rows[i])
			}
		}
		return sel
	}
	for i, at := range l.At {
		if vals[at] == want {
			sel = append(sel, l.Rows[i])
		}
	}
	return sel
}
