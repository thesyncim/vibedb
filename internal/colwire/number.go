package colwire

import (
	"math/bits"
)

// Strings that are one number between constant text, such as user4711@host or
// order-17, travel as the text once and the numbers as integers. The digit
// template covers numbers padded to one width; this covers the rest.

// maxNumberDigits keeps every number an int64.
const maxNumberDigits = 18

// numberStrings describes a column's strings as prefix, number, suffix.
type numberStrings struct {
	prefix, suffix int // bytes around the number in the first string
	values         []int64
	plan           vecPlan
}

// buildNumbers checks that every string is one text around a number without
// leading zeros, fills e.numbers, and reports the layout's size.
func (e *Encoder) buildNumbers(b *colBuilder) (int, bool) {
	n := &e.numbers
	first := b.strData[1 : 1+b.strLens[0]]
	prefix, suffix := len(first), len(first)
	pos := 1
	for i, l := range b.strLens {
		s := b.strData[pos : pos+int(l)]
		pos += int(l) + 1
		prefix = commonPrefix(first[:min(prefix, len(s))], s)
		suffix = commonSuffix(first[len(first)-min(suffix, len(s)):], s)
		// Different strings that share little more than a digit's place are
		// the usual case, so give up on them early.
		if i&63 == 7 && !numberBetween(s, trimPrefix(first, prefix), trimSuffix(first, suffix)) {
			return 0, false
		}
	}
	// A digit the strings share belongs to their numbers.
	prefix, suffix = trimPrefix(first, prefix), trimSuffix(first, suffix)
	if prefix > maxTemplateLen || suffix > maxTemplateLen {
		return 0, false
	}
	n.prefix, n.suffix = prefix, suffix
	if cap(n.values) < len(b.strLens) {
		n.values = make([]int64, len(b.strLens))
	}
	n.values = n.values[:len(b.strLens)]
	pos = 1
	for i, l := range b.strLens {
		s := b.strData[pos : pos+int(l)]
		pos += int(l) + 1
		if !numberBetween(s, prefix, suffix) {
			return 0, false
		}
		v := int64(0)
		for _, c := range s[prefix : len(s)-suffix] {
			v = v*10 + int64(c-'0')
		}
		n.values[i] = v
	}
	n.plan = e.planVec(n.values)
	return 3 + prefix + suffix + n.plan.size, true
}

func trimPrefix(s []byte, n int) int {
	for n > 0 && s[n-1]-'0' <= 9 {
		n--
	}
	return n
}

func trimSuffix(s []byte, n int) int {
	for n > 0 && s[len(s)-n]-'0' <= 9 {
		n--
	}
	return n
}

// numberBetween reports whether s without its first prefix and last suffix
// bytes is a number of at most maxNumberDigits digits and no leading zero.
func numberBetween(s []byte, prefix, suffix int) bool {
	digits := len(s) - prefix - suffix
	if digits < 1 || digits > maxNumberDigits || digits > 1 && s[prefix] == '0' {
		return false
	}
	for _, c := range s[prefix : prefix+digits] {
		if c-'0' > 9 {
			return false
		}
	}
	return true
}

// commonPrefix returns how many leading bytes a and b share; a is no longer
// than b.
func commonPrefix(a, b []byte) int {
	for i := range a {
		if a[i] != b[i] {
			return i
		}
	}
	return len(a)
}

// commonSuffix returns how many trailing bytes a and b share; a is no longer
// than b.
func commonSuffix(a, b []byte) int {
	b = b[len(b)-len(a):]
	for i := range a {
		if a[len(a)-1-i] != b[len(b)-1-i] {
			return i
		}
	}
	return len(a)
}

func (e *Encoder) appendNumbers(dst []byte, b *colBuilder) []byte {
	n := &e.numbers
	first := b.strData[1 : 1+b.strLens[0]]
	dst = append(dst, strNumber, byte(n.prefix))
	dst = append(dst, first[:n.prefix]...)
	dst = append(dst, byte(n.suffix))
	dst = append(dst, first[len(first)-n.suffix:]...)
	return e.appendPlanned(dst, n.values, &n.plan)
}

// readNumbers spells the strings of the number layout into the arena, laid
// out as plain strings are.
func (d *Decoder) readNumbers(r *reader, s *Strings, n int) error {
	prefix := r.bytes(int(r.u8()))
	suffix := r.bytes(int(r.u8()))
	if r.bad || !cleanText(prefix) || !cleanText(suffix) {
		return ErrCorrupt
	}
	ends := d.readVec(r, n)
	if r.bad {
		return ErrCorrupt
	}
	around := len(prefix) + len(suffix) + 1
	size := 1 + n*around
	for _, v := range ends {
		if v < 0 || v >= 1e18 {
			return ErrCorrupt
		}
		size += digits10(uint64(v))
	}
	if !d.spend(r, size) {
		return ErrCorrupt
	}
	d.reserve(size)
	base := len(d.arena)
	d.arena = d.arena[:base+size]
	text := d.arena[base : base+size : base+size]
	text[0] = '"'
	at := 1
	for i, v := range ends {
		at += copy(text[at:], prefix)
		u := uint64(v)
		end := at + digits10(u)
		p := end
		for ; u >= 100; u /= 100 {
			p -= 2
			copy(text[p:p+2], digitPairs[2*(u%100):])
		}
		if u >= 10 {
			copy(text[p-2:p], digitPairs[2*u:])
		} else {
			text[p-1] = byte('0' + u)
		}
		at = end + copy(text[end:], suffix)
		text[at] = '"'
		ends[i] = int64(at)
		at++
	}
	s.data, s.ends = text, ends
	return nil
}

// cleanText reports whether s can stand inside a JSON string as it is.
func cleanText(s []byte) bool {
	for _, c := range s {
		if c == '"' || c == '\\' || c < 0x20 {
			return false
		}
	}
	return true
}

// digits10 returns the decimal digits of u, which is below 10^18.
func digits10(u uint64) int {
	// 1233/4096 is just above log10(2).
	n := bits.Len64(u|1) * 1233 >> 12
	if u >= powers10[n] {
		n++
	}
	return max(n, 1)
}

var powers10 = func() (p [19]uint64) {
	p[0] = 1
	for i := 1; i < len(p); i++ {
		p[i] = p[i-1] * 10
	}
	return p
}()
