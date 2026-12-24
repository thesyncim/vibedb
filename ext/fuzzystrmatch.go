package ext

import (
	"bytes"
	"sync"
	"unicode/utf8"
)

const (
	levStackLimit     = 255
	levMaxPooledCap   = 4096
	levMaxInputRunes  = 65536
	dmetaphoneMaxCode = 4
)

type levScratch struct {
	dp []int
	ra []rune
	rb []rune
}

var levScratchPool = sync.Pool{
	New: func() any {
		return &levScratch{
			dp: make([]int, 0, 512),
			ra: make([]rune, 0, 512),
			rb: make([]rune, 0, 512),
		}
	},
}

func putLevScratch(sc *levScratch) {
	if cap(sc.dp) <= levMaxPooledCap && cap(sc.ra) <= levMaxPooledCap && cap(sc.rb) <= levMaxPooledCap {
		levScratchPool.Put(sc)
	}
}

// Levenshtein computes the exact rune-level Levenshtein edit distance between
// UTF-8 strings a and b with 0 B/op, 0 allocs/op for inputs <= 255 runes via a
// stack-allocated [256]uint16 DP row (and bounded pooled fallback for longer
// inputs).
func Levenshtein(a, b []byte) int {
	return LevenshteinWeighted(a, b, 1, 1, 1)
}

// LevenshteinWeighted computes the weighted rune-level Levenshtein distance
// with custom insertion, deletion, and substitution costs.
func LevenshteinWeighted(a, b []byte, insCost, delCost, subCost int) int {
	if bytes.Equal(a, b) {
		return 0
	}
	if isAllASCII(a) && isAllASCII(b) {
		return levenshteinASCII(a, b, insCost, delCost, subCost)
	}
	return levenshteinUTF8(a, b, insCost, delCost, subCost)
}

func levenshteinASCII(a, b []byte, insCost, delCost, subCost int) int {
	// Strip common prefix and suffix before running DP.
	for len(a) > 0 && len(b) > 0 && a[0] == b[0] {
		a = a[1:]
		b = b[1:]
	}
	for len(a) > 0 && len(b) > 0 && a[len(a)-1] == b[len(b)-1] {
		a = a[:len(a)-1]
		b = b[:len(b)-1]
	}
	n, m := len(a), len(b)
	if n == 0 {
		return m * insCost
	}
	if m == 0 {
		return n * delCost
	}
	if m > n {
		a, b = b, a
		n, m = m, n
		insCost, delCost = delCost, insCost
	}
	if m <= levStackLimit && insCost == 1 && delCost == 1 && subCost == 1 && n < 65535 {
		var dp [levStackLimit + 1]uint16
		for j := 0; j <= m; j++ {
			dp[j] = uint16(j)
		}
		for i := 1; i <= n; i++ {
			ca := a[i-1]
			diag := dp[0]
			dp[0] = uint16(i)
			left := dp[0]
			for j := 1; j <= m; j++ {
				up := dp[j]
				v := diag
				if ca != b[j-1] {
					v++
				}
				if d := up + 1; d < v {
					v = d
				}
				if ins := left + 1; ins < v {
					v = ins
				}
				diag = up
				dp[j] = v
				left = v
			}
		}
		return int(dp[m])
	}
	if m <= levStackLimit {
		var dp [levStackLimit + 1]int
		for j := 0; j <= m; j++ {
			dp[j] = j * insCost
		}
		for i := 1; i <= n; i++ {
			ca := a[i-1]
			diag := dp[0]
			dp[0] = i * delCost
			left := dp[0]
			for j := 1; j <= m; j++ {
				up := dp[j]
				v := diag
				if ca != b[j-1] {
					v += subCost
				}
				if d := up + delCost; d < v {
					v = d
				}
				if ins := left + insCost; ins < v {
					v = ins
				}
				diag = up
				dp[j] = v
				left = v
			}
		}
		return dp[m]
	}

	sc := levScratchPool.Get().(*levScratch)
	if cap(sc.dp) < m+1 {
		sc.dp = make([]int, m+1)
	} else {
		sc.dp = sc.dp[:m+1]
	}
	dp := sc.dp
	for j := 0; j <= m; j++ {
		dp[j] = j * insCost
	}
	for i := 1; i <= n; i++ {
		ca := a[i-1]
		diag := dp[0]
		dp[0] = i * delCost
		left := dp[0]
		for j := 1; j <= m; j++ {
			up := dp[j]
			v := diag
			if ca != b[j-1] {
				v += subCost
			}
			if d := up + delCost; d < v {
				v = d
			}
			if ins := left + insCost; ins < v {
				v = ins
			}
			diag = up
			dp[j] = v
			left = v
		}
	}
	res := dp[m]
	putLevScratch(sc)
	return res
}

func decodeRunesInto(dst []rune, s []byte) []rune {
	for i := 0; i < len(s); {
		if s[i] < utf8.RuneSelf {
			dst = append(dst, rune(s[i]))
			i++
			continue
		}
		r, sz := utf8.DecodeRune(s[i:])
		dst = append(dst, r)
		i += sz
	}
	return dst
}

func levenshteinUTF8(a, b []byte, insCost, delCost, subCost int) int {
	na := utf8.RuneCount(a)
	nb := utf8.RuneCount(b)
	if na <= levStackLimit && nb <= levStackLimit {
		var bufA [levStackLimit]rune
		var bufB [levStackLimit]rune
		ra := decodeRunesInto(bufA[:0], a)
		rb := decodeRunesInto(bufB[:0], b)
		return levenshteinRunes(ra, rb, insCost, delCost, subCost)
	}
	sc := levScratchPool.Get().(*levScratch)
	if cap(sc.ra) < na {
		sc.ra = make([]rune, 0, na)
	}
	if cap(sc.rb) < nb {
		sc.rb = make([]rune, 0, nb)
	}
	ra := decodeRunesInto(sc.ra[:0], a)
	rb := decodeRunesInto(sc.rb[:0], b)
	sc.ra = ra
	sc.rb = rb
	res := levenshteinRunesPooled(ra, rb, insCost, delCost, subCost, sc)
	putLevScratch(sc)
	return res
}

func levenshteinRunes(ra, rb []rune, insCost, delCost, subCost int) int {
	for len(ra) > 0 && len(rb) > 0 && ra[0] == rb[0] {
		ra = ra[1:]
		rb = rb[1:]
	}
	for len(ra) > 0 && len(rb) > 0 && ra[len(ra)-1] == rb[len(rb)-1] {
		ra = ra[:len(ra)-1]
		rb = rb[:len(rb)-1]
	}
	n, m := len(ra), len(rb)
	if n == 0 {
		return m * insCost
	}
	if m == 0 {
		return n * delCost
	}
	if m > n {
		ra, rb = rb, ra
		n, m = m, n
		insCost, delCost = delCost, insCost
	}
	if insCost == 1 && delCost == 1 && subCost == 1 {
		var dp [levStackLimit + 1]uint16
		for j := 0; j <= m; j++ {
			dp[j] = uint16(j)
		}
		for i := 1; i <= n; i++ {
			ca := ra[i-1]
			diag := dp[0]
			dp[0] = uint16(i)
			left := dp[0]
			for j := 1; j <= m; j++ {
				up := dp[j]
				v := diag
				if ca != rb[j-1] {
					v++
				}
				if d := up + 1; d < v {
					v = d
				}
				if ins := left + 1; ins < v {
					v = ins
				}
				diag = up
				dp[j] = v
				left = v
			}
		}
		return int(dp[m])
	}
	var dp [levStackLimit + 1]int
	for j := 0; j <= m; j++ {
		dp[j] = j * insCost
	}
	for i := 1; i <= n; i++ {
		ca := ra[i-1]
		diag := dp[0]
		dp[0] = i * delCost
		left := dp[0]
		for j := 1; j <= m; j++ {
			up := dp[j]
			v := diag
			if ca != rb[j-1] {
				v += subCost
			}
			if d := up + delCost; d < v {
				v = d
			}
			if ins := left + insCost; ins < v {
				v = ins
			}
			diag = up
			dp[j] = v
			left = v
		}
	}
	return dp[m]
}

func levenshteinRunesPooled(ra, rb []rune, insCost, delCost, subCost int, sc *levScratch) int {
	for len(ra) > 0 && len(rb) > 0 && ra[0] == rb[0] {
		ra = ra[1:]
		rb = rb[1:]
	}
	for len(ra) > 0 && len(rb) > 0 && ra[len(ra)-1] == rb[len(rb)-1] {
		ra = ra[:len(ra)-1]
		rb = rb[:len(rb)-1]
	}
	n, m := len(ra), len(rb)
	if n == 0 {
		return m * insCost
	}
	if m == 0 {
		return n * delCost
	}
	if m > n {
		ra, rb = rb, ra
		n, m = m, n
		insCost, delCost = delCost, insCost
	}
	if cap(sc.dp) < m+1 {
		sc.dp = make([]int, m+1)
	} else {
		sc.dp = sc.dp[:m+1]
	}
	dp := sc.dp
	for j := 0; j <= m; j++ {
		dp[j] = j * insCost
	}
	for i := 1; i <= n; i++ {
		ca := ra[i-1]
		diag := dp[0]
		dp[0] = i * delCost
		left := dp[0]
		for j := 1; j <= m; j++ {
			up := dp[j]
			v := diag
			if ca != rb[j-1] {
				v += subCost
			}
			if d := up + delCost; d < v {
				v = d
			}
			if ins := left + insCost; ins < v {
				v = ins
			}
			diag = up
			dp[j] = v
			left = v
		}
	}
	return dp[m]
}

// LevenshteinLessEqual computes the exact edit distance if it is <= maxD, or
// returns maxD + 1 immediately once the banded DP proves distance > maxD.
// Executes with 0 B/op, 0 allocs/op on strings <= 255 runes.
func LevenshteinLessEqual(a, b []byte, maxD int) int {
	if bytes.Equal(a, b) {
		return 0
	}
	if maxD <= 0 {
		return maxD + 1
	}
	if isAllASCII(a) && isAllASCII(b) {
		return levenshteinLessEqualASCII(a, b, maxD)
	}
	return levenshteinLessEqualUTF8(a, b, maxD)
}

func levenshteinLessEqualASCII(a, b []byte, maxD int) int {
	for len(a) > 0 && len(b) > 0 && a[0] == b[0] {
		a = a[1:]
		b = b[1:]
	}
	for len(a) > 0 && len(b) > 0 && a[len(a)-1] == b[len(b)-1] {
		a = a[:len(a)-1]
		b = b[:len(b)-1]
	}
	n, m := len(a), len(b)
	if n == 0 {
		if m > maxD {
			return maxD + 1
		}
		return m
	}
	if m == 0 {
		if n > maxD {
			return maxD + 1
		}
		return n
	}
	diff := n - m
	if diff < 0 {
		diff = -diff
	}
	if diff > maxD {
		return maxD + 1
	}
	if m > n {
		a, b = b, a
		n, m = m, n
	}
	if m <= levStackLimit && maxD < 65534 {
		inf := uint16(maxD + 1)
		var dp [levStackLimit + 1]uint16
		for j := 0; j <= m; j++ {
			if j <= maxD {
				dp[j] = uint16(j)
			} else {
				dp[j] = inf
			}
		}
		for i := 1; i <= n; i++ {
			ca := a[i-1]
			lo := i - maxD
			if lo < 1 {
				lo = 1
			}
			hi := i + maxD
			if hi > m {
				hi = m
			}
			var diag, left uint16
			if lo == 1 {
				diag = dp[0]
				if i <= maxD {
					dp[0] = uint16(i)
				} else {
					dp[0] = inf
				}
				left = dp[0]
			} else {
				diag = dp[lo-1]
				dp[lo-1] = inf
				left = inf
			}
			rowMin := left
			for j := lo; j <= hi; j++ {
				up := dp[j]
				v := diag
				if ca != b[j-1] {
					v++
				}
				if d := up + 1; d < v {
					v = d
				}
				if ins := left + 1; ins < v {
					v = ins
				}
				if v > inf {
					v = inf
				}
				diag = up
				dp[j] = v
				left = v
				if v < rowMin {
					rowMin = v
				}
			}
			if int(rowMin) > maxD {
				return maxD + 1
			}
		}
		if int(dp[m]) > maxD {
			return maxD + 1
		}
		return int(dp[m])
	}
	// Longer inputs fall back to banded pooled DP.
	sc := levScratchPool.Get().(*levScratch)
	if cap(sc.dp) < m+1 {
		sc.dp = make([]int, m+1)
	} else {
		sc.dp = sc.dp[:m+1]
	}
	dp := sc.dp
	inf := maxD + 1
	for j := 0; j <= m; j++ {
		if j <= maxD {
			dp[j] = j
		} else {
			dp[j] = inf
		}
	}
	for i := 1; i <= n; i++ {
		ca := a[i-1]
		lo := i - maxD
		if lo < 1 {
			lo = 1
		}
		hi := i + maxD
		if hi > m {
			hi = m
		}
		var diag, left int
		if lo == 1 {
			diag = dp[0]
			if i <= maxD {
				dp[0] = i
			} else {
				dp[0] = inf
			}
			left = dp[0]
		} else {
			diag = dp[lo-1]
			dp[lo-1] = inf
			left = inf
		}
		rowMin := left
		for j := lo; j <= hi; j++ {
			up := dp[j]
			v := diag
			if ca != b[j-1] {
				v++
			}
			if d := up + 1; d < v {
				v = d
			}
			if ins := left + 1; ins < v {
				v = ins
			}
			if v > inf {
				v = inf
			}
			diag = up
			dp[j] = v
			left = v
			if v < rowMin {
				rowMin = v
			}
		}
		if rowMin > maxD {
			putLevScratch(sc)
			return maxD + 1
		}
	}
	res := dp[m]
	putLevScratch(sc)
	if res > maxD {
		return maxD + 1
	}
	return res
}

func levenshteinLessEqualUTF8(a, b []byte, maxD int) int {
	na := utf8.RuneCount(a)
	nb := utf8.RuneCount(b)
	diff := na - nb
	if diff < 0 {
		diff = -diff
	}
	if diff > maxD {
		return maxD + 1
	}
	if na <= levStackLimit && nb <= levStackLimit {
		var bufA [levStackLimit]rune
		var bufB [levStackLimit]rune
		ra := decodeRunesInto(bufA[:0], a)
		rb := decodeRunesInto(bufB[:0], b)
		return levenshteinLessEqualRunes(ra, rb, maxD)
	}
	d := levenshteinUTF8(a, b, 1, 1, 1)
	if d > maxD {
		return maxD + 1
	}
	return d
}

func levenshteinLessEqualRunes(ra, rb []rune, maxD int) int {
	for len(ra) > 0 && len(rb) > 0 && ra[0] == rb[0] {
		ra = ra[1:]
		rb = rb[1:]
	}
	for len(ra) > 0 && len(rb) > 0 && ra[len(ra)-1] == rb[len(rb)-1] {
		ra = ra[:len(ra)-1]
		rb = rb[:len(rb)-1]
	}
	n, m := len(ra), len(rb)
	if n == 0 {
		if m > maxD {
			return maxD + 1
		}
		return m
	}
	if m == 0 {
		if n > maxD {
			return maxD + 1
		}
		return n
	}
	diff := n - m
	if diff < 0 {
		diff = -diff
	}
	if diff > maxD {
		return maxD + 1
	}
	if m > n {
		ra, rb = rb, ra
		n, m = m, n
	}
	inf := uint16(maxD + 1)
	if maxD >= 65534 {
		d := levenshteinRunes(ra, rb, 1, 1, 1)
		if d > maxD {
			return maxD + 1
		}
		return d
	}
	var dp [levStackLimit + 1]uint16
	for j := 0; j <= m; j++ {
		if j <= maxD {
			dp[j] = uint16(j)
		} else {
			dp[j] = inf
		}
	}
	for i := 1; i <= n; i++ {
		ca := ra[i-1]
		lo := i - maxD
		if lo < 1 {
			lo = 1
		}
		hi := i + maxD
		if hi > m {
			hi = m
		}
		var diag, left uint16
		if lo == 1 {
			diag = dp[0]
			if i <= maxD {
				dp[0] = uint16(i)
			} else {
				dp[0] = inf
			}
			left = dp[0]
		} else {
			diag = dp[lo-1]
			dp[lo-1] = inf
			left = inf
		}
		rowMin := left
		for j := lo; j <= hi; j++ {
			up := dp[j]
			v := diag
			if ca != rb[j-1] {
				v++
			}
			if d := up + 1; d < v {
				v = d
			}
			if ins := left + 1; ins < v {
				v = ins
			}
			if v > inf {
				v = inf
			}
			diag = up
			dp[j] = v
			left = v
			if v < rowMin {
				rowMin = v
			}
		}
		if int(rowMin) > maxD {
			return maxD + 1
		}
	}
	if int(dp[m]) > maxD {
		return maxD + 1
	}
	return int(dp[m])
}

// soundexDigits maps 'A'..'Z' to American Soundex digit bytes ('0' for vowels/H/W/Y).
const soundexDigits = "01230120022455012623010202"

// AppendSoundex appends the 4-character American/NARA Soundex code for src
// directly into dst with 0 B/op, 0 allocs/op. Returns dst unchanged when src
// contains no ASCII letters.
func AppendSoundex(dst, src []byte) []byte {
	i := 0
	var first byte
	for i < len(src) {
		c := src[i]
		i++
		if c >= 'a' && c <= 'z' {
			c -= 'a' - 'A'
		}
		if c >= 'A' && c <= 'Z' {
			first = c
			break
		}
	}
	if first == 0 {
		return dst
	}
	var out [4]byte
	out[0] = first
	out[1], out[2], out[3] = '0', '0', '0'
	pos := 1
	prev := soundexDigits[first-'A']

	for ; i < len(src) && pos < 4; i++ {
		c := src[i]
		if c >= 'a' && c <= 'z' {
			c -= 'a' - 'A'
		}
		if c < 'A' || c > 'Z' {
			continue
		}
		// In NARA Soundex, H and W are transparent between identical consonant digits;
		// vowels (A,E,I,O,U,Y) separate identical consonant digits.
		if c == 'H' || c == 'W' {
			continue
		}
		code := soundexDigits[c-'A']
		if code == '0' {
			prev = '0'
			continue
		}
		if code != prev {
			out[pos] = code
			pos++
			prev = code
		}
	}
	return append(dst, out[:]...)
}

// --- Zero-alloc Double Metaphone (Lawrence Philips / PostgreSQL fuzzystrmatch) ---

type dmBuilder struct {
	pri    [8]byte
	alt    [8]byte
	priLen int
	altLen int
}

func (b *dmBuilder) add(p, a string) {
	for i := 0; i < len(p) && b.priLen < dmetaphoneMaxCode; i++ {
		b.pri[b.priLen] = p[i]
		b.priLen++
	}
	if a == "" {
		a = p
	}
	for i := 0; i < len(a) && b.altLen < dmetaphoneMaxCode; i++ {
		b.alt[b.altLen] = a[i]
		b.altLen++
	}
}

func (b *dmBuilder) addPrimaryOnly(p string) {
	for i := 0; i < len(p) && b.priLen < dmetaphoneMaxCode; i++ {
		b.pri[b.priLen] = p[i]
		b.priLen++
	}
}

func dmIsVowel(c byte) bool {
	return c == 'A' || c == 'E' || c == 'I' || c == 'O' || c == 'U' || c == 'Y'
}

func dmAt(s []byte, pos int) byte {
	if pos < 0 || pos >= len(s) {
		return 0
	}
	return s[pos]
}

func dmMatch1(s []byte, pos int, t string) bool {
	if pos < 0 || pos+len(t) > len(s) {
		return false
	}
	for i := 0; i < len(t); i++ {
		if s[pos+i] != t[i] {
			return false
		}
	}
	return true
}

func dmMatch2(s []byte, pos int, t1, t2 string) bool {
	return dmMatch1(s, pos, t1) || dmMatch1(s, pos, t2)
}

func dmMatch3(s []byte, pos int, t1, t2, t3 string) bool {
	return dmMatch1(s, pos, t1) || dmMatch1(s, pos, t2) || dmMatch1(s, pos, t3)
}

func dmMatch4(s []byte, pos int, t1, t2, t3, t4 string) bool {
	return dmMatch1(s, pos, t1) || dmMatch1(s, pos, t2) || dmMatch1(s, pos, t3) || dmMatch1(s, pos, t4)
}

func dmIsSlavoGermanic(s []byte) bool {
	for i := 0; i < len(s); i++ {
		if s[i] == 'W' || s[i] == 'K' {
			return true
		}
		if s[i] == 'C' && i+1 < len(s) && s[i+1] == 'Z' {
			return true
		}
	}
	return false
}

// normalizeDMInput uppercases src into a stack buffer while handling Latin
// diacritics and preserving 'Ç' (as 0xC7 sentinel -> S) and 'Ñ' (-> N).
func normalizeDMInput(dst []byte, src []byte) []byte {
	for i := 0; i < len(src) && len(dst) < cap(dst); {
		c := src[i]
		if c < utf8.RuneSelf {
			if c >= 'a' && c <= 'z' {
				c -= 'a' - 'A'
			}
			if (c >= 'A' && c <= 'Z') || c == ' ' {
				dst = append(dst, c)
			}
			i++
			continue
		}
		r, sz := utf8.DecodeRune(src[i:])
		i += sz
		if r == 'Ç' || r == 'ç' {
			dst = append(dst, 0xC7) // sentinel for cedilla -> S
			continue
		}
		if r >= 0x00C0 && r < 0x0180 {
			entry := latinUnaccentTable[r-0x00C0]
			for k := 0; k < 2 && entry[k] != 0 && len(dst) < cap(dst); k++ {
				ch := entry[k]
				if ch >= 'a' && ch <= 'z' {
					ch -= 'a' - 'A'
				}
				dst = append(dst, ch)
			}
		}
	}
	return dst
}

func computeDoubleMetaphone(src []byte) dmBuilder {
	var buf [256]byte
	s := normalizeDMInput(buf[:0], src)
	n := len(s)
	var b dmBuilder
	if n == 0 {
		return b
	}
	last := n - 1
	slavo := dmIsSlavoGermanic(s)
	cur := 0

	// Skip silent leading prefixes GN, KN, PN, WR, PS.
	if dmMatch4(s, 0, "GN", "KN", "PN", "WR") || dmMatch1(s, 0, "PS") {
		cur++
	}
	// Initial X pronounced as S.
	if s[0] == 'X' {
		b.add("S", "S")
		cur++
	}

	for cur < n && (b.priLen < dmetaphoneMaxCode || b.altLen < dmetaphoneMaxCode) {
		switch s[cur] {
		case 'A', 'E', 'I', 'O', 'U', 'Y':
			if cur == 0 {
				b.add("A", "A")
			}
			cur++
		case 'B':
			b.add("P", "P")
			if dmAt(s, cur+1) == 'B' {
				cur += 2
			} else {
				cur++
			}
		case 0xC7: // Ç
			b.add("S", "S")
			cur++
		case 'C':
			switch {
			case dmMatch1(s, cur, "CH"):
				if cur > 0 && dmMatch1(s, cur, "CHAE") {
					b.add("K", "X")
				} else if cur == 0 && (dmMatch2(s, cur+1, "HARAC", "HARIS") || dmMatch4(s, cur+1, "HOR", "HYM", "HIA", "HEM")) && !dmMatch1(s, 0, "CHORE") {
					b.add("K", "K")
				} else if dmMatch2(s, 0, "VAN ", "VON ") || dmMatch1(s, 0, "SCH") ||
					dmMatch3(s, cur-2, "ORCHES", "ARCHIT", "ORCHID") ||
					dmMatch2(s, cur+2, "T", "S") ||
					((dmMatch4(s, cur-1, "A", "O", "U", "E") || cur == 0) &&
						(dmMatch4(s, cur+2, "L", "R", "N", "M") || dmMatch4(s, cur+2, "B", "H", "F", "V") || dmMatch2(s, cur+2, "W", " "))) {
					b.add("K", "K")
				} else if cur > 0 {
					if dmMatch1(s, 0, "MC") {
						b.add("K", "K")
					} else {
						b.add("X", "K")
					}
				} else {
					b.add("X", "X")
				}
				cur += 2
			case dmMatch1(s, cur, "CZ") && !dmMatch1(s, cur-2, "WICZ"):
				b.add("S", "X")
				cur += 2
			case dmMatch1(s, cur+1, "CIA"):
				b.add("X", "X")
				cur += 3
			case dmMatch1(s, cur, "CC") && !(cur == 1 && s[0] == 'M'):
				if dmMatch3(s, cur+2, "I", "E", "H") && !dmMatch1(s, cur+2, "HU") {
					if (cur == 1 && s[cur-1] == 'A') || dmMatch2(s, cur-1, "UCCEE", "UCCES") {
						b.add("KS", "KS")
					} else {
						b.add("X", "X")
					}
					cur += 3
				} else {
					b.add("K", "K")
					cur += 2
				}
			case dmMatch3(s, cur, "CK", "CG", "CQ"):
				b.add("K", "K")
				cur += 2
			case dmMatch3(s, cur, "CI", "CE", "CY"):
				if dmMatch3(s, cur, "CIO", "CIE", "CIA") {
					b.add("S", "X")
				} else {
					b.add("S", "S")
				}
				cur += 2
			default:
				b.add("K", "K")
				if dmMatch3(s, cur+1, " C", " Q", " G") {
					cur += 3
				} else if dmMatch3(s, cur+1, "C", "K", "Q") && !dmMatch2(s, cur+1, "CE", "CI") {
					cur += 2
				} else {
					cur++
				}
			}
		case 'D':
			if dmMatch1(s, cur, "DG") {
				if dmMatch3(s, cur+2, "I", "E", "Y") {
					b.add("J", "J")
					cur += 3
				} else {
					b.add("TK", "TK")
					cur += 2
				}
			} else if dmMatch2(s, cur, "DT", "DD") {
				b.add("T", "T")
				cur += 2
			} else {
				b.add("T", "T")
				cur++
			}
		case 'F':
			b.add("F", "F")
			if dmAt(s, cur+1) == 'F' {
				cur += 2
			} else {
				cur++
			}
		case 'G':
			switch {
			case dmAt(s, cur+1) == 'H':
				if cur > 0 && !dmIsVowel(dmAt(s, cur-1)) {
					b.add("K", "K")
				} else if cur == 0 {
					if dmAt(s, cur+2) == 'I' {
						b.add("J", "J")
					} else {
						b.add("K", "K")
					}
				} else if (cur > 1 && dmMatch3(s, cur-2, "B", "H", "D")) ||
					(cur > 2 && dmMatch3(s, cur-3, "B", "H", "D")) ||
					(cur > 3 && dmMatch2(s, cur-4, "B", "H")) {
					// silent GH (e.g. Hugh, bough)
				} else if cur > 2 && dmAt(s, cur-1) == 'U' && dmMatch4(s, cur-3, "C", "G", "L", "R") || (cur > 2 && dmAt(s, cur-1) == 'U' && dmAt(s, cur-3) == 'T') {
					b.add("F", "F")
				} else if cur > 0 && dmAt(s, cur-1) != 'I' {
					b.add("K", "K")
				}
				cur += 2
			case dmAt(s, cur+1) == 'N':
				if cur == 1 && dmIsVowel(s[0]) && !slavo {
					b.add("KN", "N")
				} else if !dmMatch1(s, cur+2, "EY") && dmAt(s, cur+1) != 'Y' && !slavo {
					b.add("N", "KN")
				} else {
					b.add("KN", "KN")
				}
				cur += 2
			case dmMatch1(s, cur+1, "LI") && !slavo:
				b.add("KL", "L")
				cur += 2
			case cur == 0 && (dmAt(s, cur+1) == 'Y' || dmMatch4(s, cur+1, "ES", "EP", "EB", "EL") || dmMatch4(s, cur+1, "EY", "IB", "IL", "IN") || dmMatch3(s, cur+1, "IE", "EI", "ER")):
				b.add("K", "J")
				cur += 2
			case (dmMatch1(s, cur+1, "ER") || dmAt(s, cur+1) == 'Y') && !dmMatch3(s, 0, "DANGER", "RANGER", "MANGER") && !dmMatch2(s, cur-1, "E", "I") && !dmMatch2(s, cur-1, "RGY", "OGY"):
				b.add("K", "J")
				cur += 2
			case dmMatch3(s, cur+1, "E", "I", "Y") || dmMatch2(s, cur-1, "AGGI", "OGGI"):
				if dmMatch2(s, 0, "VAN ", "VON ") || dmMatch1(s, 0, "SCH") || dmMatch1(s, cur+1, "ET") {
					b.add("K", "K")
				} else if dmMatch1(s, cur+1, "IER") {
					b.add("J", "J")
				} else {
					b.add("J", "K")
				}
				cur += 2
			default:
				b.add("K", "K")
				if dmAt(s, cur+1) == 'G' {
					cur += 2
				} else {
					cur++
				}
			}
		case 'H':
			if (cur == 0 || dmIsVowel(dmAt(s, cur-1))) && dmIsVowel(dmAt(s, cur+1)) {
				b.add("H", "H")
				cur += 2
			} else {
				cur++
			}
		case 'J':
			if dmMatch1(s, cur, "JOSE") || dmMatch1(s, 0, "SAN ") {
				if (cur == 0 && dmAt(s, cur+4) == ' ') || dmMatch1(s, 0, "SAN ") {
					b.add("H", "H")
				} else {
					b.add("J", "H")
				}
				cur++
			} else {
				if cur == 0 && !dmMatch1(s, cur, "JOSE") {
					b.add("J", "A")
				} else if dmIsVowel(dmAt(s, cur-1)) && !slavo && (dmAt(s, cur+1) == 'A' || dmAt(s, cur+1) == 'O') {
					b.add("J", "H")
				} else if cur == last {
					b.addPrimaryOnly("J")
				} else if !dmMatch4(s, cur+1, "L", "T", "K", "S") && !dmMatch4(s, cur+1, "N", "M", "B", "Z") && !dmMatch3(s, cur-1, "S", "K", "L") {
					b.add("J", "J")
				}
				if dmAt(s, cur+1) == 'J' {
					cur += 2
				} else {
					cur++
				}
			}
		case 'K':
			b.add("K", "K")
			if dmAt(s, cur+1) == 'K' {
				cur += 2
			} else {
				cur++
			}
		case 'L':
			if dmAt(s, cur+1) == 'L' {
				if (cur == n-3 && dmMatch3(s, cur-1, "ILLO", "ILLA", "ALLE")) ||
					((dmMatch2(s, last-1, "AS", "OS") || dmMatch2(s, last, "A", "O")) && dmMatch1(s, cur-1, "ALLE")) {
					b.addPrimaryOnly("L")
					cur += 2
					continue
				}
				cur += 2
			} else {
				cur++
			}
			b.add("L", "L")
		case 'M':
			b.add("M", "M")
			if (dmMatch1(s, cur-1, "UMB") && (cur+1 == last || dmMatch1(s, cur+2, "ER"))) || dmAt(s, cur+1) == 'M' {
				cur += 2
			} else {
				cur++
			}
		case 'N':
			b.add("N", "N")
			if dmAt(s, cur+1) == 'N' {
				cur += 2
			} else {
				cur++
			}
		case 'P':
			if dmAt(s, cur+1) == 'H' {
				b.add("F", "F")
				cur += 2
			} else {
				b.add("P", "P")
				if dmMatch2(s, cur+1, "P", "B") {
					cur += 2
				} else {
					cur++
				}
			}
		case 'Q':
			b.add("K", "K")
			if dmAt(s, cur+1) == 'Q' {
				cur += 2
			} else {
				cur++
			}
		case 'R':
			if cur == last && !slavo && dmMatch1(s, cur-2, "IE") && !dmMatch2(s, cur-4, "ME", "MA") {
				b.add("", "R")
			} else {
				b.add("R", "R")
			}
			if dmAt(s, cur+1) == 'R' {
				cur += 2
			} else {
				cur++
			}
		case 'S':
			switch {
			case dmMatch2(s, cur-1, "ISL", "YSL"):
				cur++
			case cur == 0 && dmMatch1(s, cur, "SUGAR"):
				b.add("X", "S")
				cur++
			case dmMatch1(s, cur, "SH"):
				if dmMatch4(s, cur+1, "HEIM", "HOEK", "HOLM", "HOLZ") {
					b.add("S", "S")
				} else {
					b.add("X", "X")
				}
				cur += 2
			case dmMatch2(s, cur, "SIO", "SIA") || dmMatch1(s, cur, "SIAN"):
				if !slavo {
					b.add("S", "X")
				} else {
					b.add("S", "S")
				}
				cur += 3
			case (cur == 0 && dmMatch4(s, cur+1, "M", "N", "L", "W")) || dmAt(s, cur+1) == 'Z':
				b.add("S", "X")
				if dmAt(s, cur+1) == 'Z' {
					cur += 2
				} else {
					cur++
				}
			case dmMatch1(s, cur, "SC"):
				if dmAt(s, cur+2) == 'H' {
					if dmMatch4(s, cur+3, "OO", "ER", "EN", "UY") || dmMatch2(s, cur+3, "ED", "EM") {
						if dmMatch2(s, cur+3, "ER", "EN") {
							b.add("X", "SK")
						} else {
							b.add("SK", "SK")
						}
					} else if cur == 0 && !dmIsVowel(dmAt(s, 3)) && dmAt(s, 3) != 'W' {
						b.add("X", "S")
					} else {
						b.add("X", "X")
					}
				} else if dmMatch3(s, cur+2, "I", "E", "Y") {
					b.add("S", "S")
				} else {
					b.add("SK", "SK")
				}
				cur += 3
			default:
				if cur == last && dmMatch2(s, cur-2, "AI", "OI") {
					b.add("", "S")
				} else {
					b.add("S", "S")
				}
				if dmMatch2(s, cur+1, "S", "Z") {
					cur += 2
				} else {
					cur++
				}
			}
		case 'T':
			switch {
			case dmMatch1(s, cur, "TION") || dmMatch2(s, cur, "TIA", "TCH"):
				b.add("X", "X")
				cur += 3
			case dmMatch2(s, cur, "TH", "TTH"):
				if dmMatch2(s, cur+2, "OM", "AM") || dmMatch2(s, 0, "VAN ", "VON ") || dmMatch1(s, 0, "SCH") {
					b.add("T", "T")
				} else {
					b.add("0", "T")
				}
				cur += 2
			default:
				b.add("T", "T")
				if dmMatch2(s, cur+1, "T", "D") {
					cur += 2
				} else {
					cur++
				}
			}
		case 'V':
			b.add("F", "F")
			if dmAt(s, cur+1) == 'V' {
				cur += 2
			} else {
				cur++
			}
		case 'W':
			if dmMatch1(s, cur, "WR") {
				b.add("R", "R")
				cur += 2
			} else if cur == 0 && (dmIsVowel(dmAt(s, cur+1)) || dmMatch1(s, cur, "WH")) {
				if dmIsVowel(dmAt(s, cur+1)) {
					b.add("A", "F")
				} else {
					b.add("A", "A")
				}
				cur++
			} else if (cur == last && dmIsVowel(dmAt(s, cur-1))) ||
				dmMatch4(s, cur-1, "EWSKI", "EWSKY", "OWSKI", "OWSKY") ||
				dmMatch1(s, 0, "SCH") {
				b.add("", "F")
				cur++
			} else if dmMatch2(s, cur, "WICZ", "WITZ") {
				b.add("TS", "FX")
				cur += 4
			} else {
				cur++
			}
		case 'X':
			if !(cur == last && (dmMatch2(s, cur-3, "IAU", "EAU") || dmMatch2(s, cur-2, "AU", "OU"))) {
				b.add("KS", "KS")
			}
			if dmMatch2(s, cur+1, "C", "X") {
				cur += 2
			} else {
				cur++
			}
		case 'Z':
			if dmAt(s, cur+1) == 'H' {
				b.add("J", "J")
				cur += 2
			} else {
				if dmMatch3(s, cur+1, "ZO", "ZI", "ZA") || (slavo && cur > 0 && dmAt(s, cur-1) != 'T') {
					b.add("S", "TS")
				} else {
					b.add("S", "S")
				}
				if dmAt(s, cur+1) == 'Z' {
					cur += 2
				} else {
					cur++
				}
			}
		default:
			cur++
		}
	}
	return b
}

// AppendDMetaphone appends the primary Double Metaphone code (up to 4 chars)
// for src directly into dst with 0 B/op, 0 allocs/op.
func AppendDMetaphone(dst, src []byte) []byte {
	b := computeDoubleMetaphone(src)
	return append(dst, b.pri[:b.priLen]...)
}

// AppendDMetaphoneAlt appends the alternate Double Metaphone code (up to 4 chars)
// for src directly into dst with 0 B/op, 0 allocs/op.
func AppendDMetaphoneAlt(dst, src []byte) []byte {
	b := computeDoubleMetaphone(src)
	return append(dst, b.alt[:b.altLen]...)
}

func evalLevenshtein(dst []byte, args []Arg) ([]byte, Kind, bool, error) {
	if len(args) != 2 && len(args) != 5 {
		return dst, KindNull, false, errInvalidArg("levenshtein expects 2 or 5 arguments")
	}
	if args[0].Kind != KindText || args[1].Kind != KindText {
		return dst, KindNull, false, errInvalidArg("levenshtein source and target must be text")
	}
	if len(args[0].Bytes) > levMaxInputRunes*4 || len(args[1].Bytes) > levMaxInputRunes*4 {
		return dst, KindNull, false, errInvalidArg("levenshtein argument exceeds maximum length")
	}
	if len(args) == 2 {
		return AppendInt64(dst, int64(Levenshtein(args[0].Bytes, args[1].Bytes))), KindInt64, false, nil
	}
	if args[2].Kind != KindInt64 || args[3].Kind != KindInt64 || args[4].Kind != KindInt64 {
		return dst, KindNull, false, errInvalidArg("levenshtein costs must be int64")
	}
	ins, del, sub := int(args[2].Int64), int(args[3].Int64), int(args[4].Int64)
	if ins < 0 || del < 0 || sub < 0 {
		return dst, KindNull, false, errInvalidArg("levenshtein costs must be non-negative")
	}
	return AppendInt64(dst, int64(LevenshteinWeighted(args[0].Bytes, args[1].Bytes, ins, del, sub))), KindInt64, false, nil
}

func evalLevenshteinLessEqual(dst []byte, args []Arg) ([]byte, Kind, bool, error) {
	if len(args) != 3 && len(args) != 6 {
		return dst, KindNull, false, errInvalidArg("levenshtein_less_equal expects 3 or 6 arguments")
	}
	if args[0].Kind != KindText || args[1].Kind != KindText {
		return dst, KindNull, false, errInvalidArg("levenshtein_less_equal source and target must be text")
	}
	if len(args) == 3 {
		if args[2].Kind != KindInt64 {
			return dst, KindNull, false, errInvalidArg("levenshtein_less_equal max_d must be int64")
		}
		return AppendInt64(dst, int64(LevenshteinLessEqual(args[0].Bytes, args[1].Bytes, int(args[2].Int64)))), KindInt64, false, nil
	}
	if args[2].Kind != KindInt64 || args[3].Kind != KindInt64 || args[4].Kind != KindInt64 || args[5].Kind != KindInt64 {
		return dst, KindNull, false, errInvalidArg("levenshtein_less_equal costs and max_d must be int64")
	}
	ins, del, sub, maxD := int(args[2].Int64), int(args[3].Int64), int(args[4].Int64), int(args[5].Int64)
	if ins < 0 || del < 0 || sub < 0 {
		return dst, KindNull, false, errInvalidArg("levenshtein_less_equal costs must be non-negative")
	}
	d := LevenshteinWeighted(args[0].Bytes, args[1].Bytes, ins, del, sub)
	if d > maxD {
		d = maxD + 1
	}
	return AppendInt64(dst, int64(d)), KindInt64, false, nil
}

func evalSoundex(dst []byte, args []Arg) ([]byte, Kind, bool, error) {
	if len(args) != 1 || args[0].Kind != KindText {
		return dst, KindNull, false, errInvalidArg("soundex expects 1 text argument")
	}
	return AppendSoundex(dst, args[0].Bytes), KindText, false, nil
}

func evalDMetaphone(dst []byte, args []Arg) ([]byte, Kind, bool, error) {
	if len(args) != 1 || args[0].Kind != KindText {
		return dst, KindNull, false, errInvalidArg("dmetaphone expects 1 text argument")
	}
	return AppendDMetaphone(dst, args[0].Bytes), KindText, false, nil
}

func evalDMetaphoneAlt(dst []byte, args []Arg) ([]byte, Kind, bool, error) {
	if len(args) != 1 || args[0].Kind != KindText {
		return dst, KindNull, false, errInvalidArg("dmetaphone_alt expects 1 text argument")
	}
	return AppendDMetaphoneAlt(dst, args[0].Bytes), KindText, false, nil
}

func evalBatchLevenshtein(rows int, inputs []BatchColumn, out *BatchOutput) error {
	if len(inputs) != 2 {
		return errInvalidArg("batch levenshtein expects 2 text columns")
	}
	a, b := &inputs[0], &inputs[1]
	dst := out.ResetInt64(rows)
	for i := 0; i < rows; i++ {
		if a.IsNull(i) || b.IsNull(i) {
			out.Nulls[i] = true
			continue
		}
		dst[i] = int64(Levenshtein(a.BytesAt(i), b.BytesAt(i)))
	}
	return nil
}

func evalBatchSoundex(rows int, inputs []BatchColumn, out *BatchOutput) error {
	if len(inputs) != 1 {
		return errInvalidArg("batch soundex expects 1 text column")
	}
	in := &inputs[0]
	out.ResetBytes(KindText, rows, rows*4)
	for i := 0; i < rows; i++ {
		if in.IsNull(i) {
			out.Nulls[i] = true
			out.Offsets[i+1] = int32(len(out.Bytes))
			continue
		}
		out.Bytes = AppendSoundex(out.Bytes, in.BytesAt(i))
		out.Offsets[i+1] = int32(len(out.Bytes))
	}
	return nil
}

func registerFuzzystrmatch() {
	mustRegisterBuiltin(&Extension{
		Name:        "fuzzystrmatch",
		Version:     "1.2",
		Comment:     "determine similarities and distance between strings",
		Schema:      "public",
		Relocatable: true,
		ScalarFuncs: []ScalarFuncDef{
			{
				Name:       "levenshtein",
				MinArgs:    2,
				MaxArgs:    5,
				ReturnKind: KindInt64,
				Strict:     true,
				Volatility: VolatilityImmutable,
				Func:       ScalarFuncFunc(evalLevenshtein),
			},
			{
				Name:       "levenshtein_less_equal",
				MinArgs:    3,
				MaxArgs:    6,
				ReturnKind: KindInt64,
				Strict:     true,
				Volatility: VolatilityImmutable,
				Func:       ScalarFuncFunc(evalLevenshteinLessEqual),
			},
			{
				Name:       "soundex",
				MinArgs:    1,
				MaxArgs:    1,
				ReturnKind: KindText,
				Strict:     true,
				Volatility: VolatilityImmutable,
				Func:       ScalarFuncFunc(evalSoundex),
			},
			{
				Name:       "dmetaphone",
				MinArgs:    1,
				MaxArgs:    1,
				ReturnKind: KindText,
				Strict:     true,
				Volatility: VolatilityImmutable,
				Func:       ScalarFuncFunc(evalDMetaphone),
			},
			{
				Name:       "dmetaphone_alt",
				MinArgs:    1,
				MaxArgs:    1,
				ReturnKind: KindText,
				Strict:     true,
				Volatility: VolatilityImmutable,
				Func:       ScalarFuncFunc(evalDMetaphoneAlt),
			},
		},
		BatchFuncs: []BatchFuncDef{
			{
				Name:       "levenshtein",
				MinArgs:    2,
				MaxArgs:    2,
				ReturnKind: KindInt64,
				Func:       BatchFuncFunc(evalBatchLevenshtein),
			},
			{
				Name:       "soundex",
				MinArgs:    1,
				MaxArgs:    1,
				ReturnKind: KindText,
				Func:       BatchFuncFunc(evalBatchSoundex),
			},
		},
	})
}
