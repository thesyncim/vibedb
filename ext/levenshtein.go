package ext

import (
	"bytes"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/internal/memlife"
)

const (
	levStackLimit    = 255
	levMaxPooledCap  = 4096
	levMaxInputRunes = 65536
)

type levScratch struct {
	dp []int
	ra []rune
	rb []rune
}

var levScratchPool = memlife.NewPool(func() *levScratch {
	return &levScratch{
		dp: make([]int, 0, 512),
		ra: make([]rune, 0, 512),
		rb: make([]rune, 0, 512),
	}
}, (*levScratch).resetForPool)

func (sc *levScratch) resetForPool() bool {
	sc.dp = memlife.ReuseCap(sc.dp, levMaxPooledCap)
	sc.ra = memlife.ReuseCap(sc.ra, levMaxPooledCap)
	sc.rb = memlife.ReuseCap(sc.rb, levMaxPooledCap)
	return true
}

func (sc *levScratch) row(n int) []int {
	if cap(sc.dp) < n {
		sc.dp = make([]int, n)
	} else {
		sc.dp = sc.dp[:n]
	}
	return sc.dp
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

func trimLevASCII(a, b []byte) ([]byte, []byte) {
	for len(a) > 0 && len(b) > 0 && a[0] == b[0] {
		a = a[1:]
		b = b[1:]
	}
	for len(a) > 0 && len(b) > 0 && a[len(a)-1] == b[len(b)-1] {
		a = a[:len(a)-1]
		b = b[:len(b)-1]
	}
	return a, b
}

func levenshteinASCII(a, b []byte, insCost, delCost, subCost int) int {
	a, b = trimLevASCII(a, b)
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
	var dp []int
	var sc *levScratch
	if m > levStackLimit {
		sc = levScratchPool.Get()
		dp = sc.row(m + 1)
	} else {
		var stack [levStackLimit + 1]int
		dp = stack[:]
	}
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
	if sc != nil {
		levScratchPool.Put(sc)
	}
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
		return levenshteinRunes(ra, rb, insCost, delCost, subCost, nil)
	}
	sc := levScratchPool.Get()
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
	res := levenshteinRunes(ra, rb, insCost, delCost, subCost, sc)
	levScratchPool.Put(sc)
	return res
}

func trimLevRunes(ra, rb []rune) ([]rune, []rune) {
	for len(ra) > 0 && len(rb) > 0 && ra[0] == rb[0] {
		ra = ra[1:]
		rb = rb[1:]
	}
	for len(ra) > 0 && len(rb) > 0 && ra[len(ra)-1] == rb[len(rb)-1] {
		ra = ra[:len(ra)-1]
		rb = rb[:len(rb)-1]
	}
	return ra, rb
}

// sc is nil when both decoded inputs fit on the stack.
func levenshteinRunes(ra, rb []rune, insCost, delCost, subCost int, sc *levScratch) int {
	ra, rb = trimLevRunes(ra, rb)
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
	if sc == nil && insCost == 1 && delCost == 1 && subCost == 1 {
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
	var dp []int
	if sc != nil {
		dp = sc.row(m + 1)
	} else {
		var stack [levStackLimit + 1]int
		dp = stack[:]
	}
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
	a, b = trimLevASCII(a, b)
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
	sc := levScratchPool.Get()
	dp := sc.row(m + 1)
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
			levScratchPool.Put(sc)
			return maxD + 1
		}
	}
	res := dp[m]
	levScratchPool.Put(sc)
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
	ra, rb = trimLevRunes(ra, rb)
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
		d := levenshteinRunes(ra, rb, 1, 1, 1, nil)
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
