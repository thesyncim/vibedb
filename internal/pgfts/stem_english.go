package pgfts

func isENConsonant(w []byte, i int) bool {
	switch w[i] {
	case 'a', 'e', 'i', 'o', 'u':
		return false
	case 'y':
		if i == 0 {
			return true
		}
		return !isENConsonant(w, i-1)
	default:
		return true
	}
}

// enMeasure computes Porter's consonant-sequence measure m for w[:end].
func enMeasure(w []byte, end int) int {
	m := 0
	i := 0
	for i < end && isENConsonant(w, i) {
		i++
	}
	for i < end {
		for i < end && !isENConsonant(w, i) {
			i++
		}
		if i >= end {
			break
		}
		for i < end && isENConsonant(w, i) {
			i++
		}
		m++
	}
	return m
}

func enHasVowel(w []byte, end int) bool {
	for i := 0; i < end; i++ {
		if !isENConsonant(w, i) {
			return true
		}
	}
	return false
}

func enDoubleConsonant(w []byte, end int) bool {
	if end < 2 {
		return false
	}
	return w[end-1] == w[end-2] && isENConsonant(w, end-1)
}

// enCVC reports whether w[:end] ends with a short syllable: consonant-vowel-
// consonant (not ending in w, x, y), or a 2-letter vowel-consonant word start
// per Snowball/Porter2 (protecting "ate", "use", "age", "ice" from losing -e).
func enCVC(w []byte, end int) bool {
	if end == 2 {
		return !isENConsonant(w, 0) && isENConsonant(w, 1)
	}
	if end < 3 {
		return false
	}
	if !isENConsonant(w, end-1) || isENConsonant(w, end-2) || !isENConsonant(w, end-3) {
		return false
	}
	c := w[end-1]
	return c != 'w' && c != 'x' && c != 'y'
}

func hasSuffixStr(w []byte, suf string) bool {
	if len(w) < len(suf) {
		return false
	}
	base := len(w) - len(suf)
	for i := 0; i < len(suf); i++ {
		if w[base+i] != suf[i] {
			return false
		}
	}
	return true
}

func replaceSuffix(w []byte, sufLen int, repl string) []byte {
	w = w[:len(w)-sufLen]
	return append(w, repl...)
}

// stemEnglishInPlace runs the classic Porter stemmer in place on a lowercase
// ASCII word slice with 0 heap allocations. Numeric/identifier tokens and
// words shorter than 3 bytes pass through untouched.
func stemEnglishInPlace(w []byte) []byte {
	if len(w) < 3 {
		return w
	}
	for _, b := range w {
		if b < 'a' || b > 'z' {
			return w
		}
	}

	// Step 1a: plurals.
	if hasSuffixStr(w, "sses") {
		w = w[:len(w)-2]
	} else if hasSuffixStr(w, "ies") {
		w = w[:len(w)-2]
	} else if !hasSuffixStr(w, "ss") && w[len(w)-1] == 's' {
		w = w[:len(w)-1]
	}

	// Step 1b: -eed, -ed, -ing.
	step1bExtra := false
	if hasSuffixStr(w, "eed") {
		stem := len(w) - 3
		if enMeasure(w, stem) > 0 {
			w = w[:len(w)-1]
		}
	} else if hasSuffixStr(w, "ed") {
		stem := len(w) - 2
		if enHasVowel(w, stem) {
			w = w[:stem]
			step1bExtra = true
		}
	} else if hasSuffixStr(w, "ing") {
		stem := len(w) - 3
		if enHasVowel(w, stem) {
			w = w[:stem]
			step1bExtra = true
		}
	}

	if step1bExtra {
		if hasSuffixStr(w, "at") || hasSuffixStr(w, "bl") || hasSuffixStr(w, "iz") {
			w = append(w, 'e')
		} else if enDoubleConsonant(w, len(w)) {
			last := w[len(w)-1]
			if last != 'l' && last != 's' && last != 'z' {
				w = w[:len(w)-1]
			}
		} else if enMeasure(w, len(w)) == 1 && enCVC(w, len(w)) {
			w = append(w, 'e')
		}
	}

	// Step 1c: trailing -y -> -i when stem contains a vowel.
	if len(w) > 1 && w[len(w)-1] == 'y' && enHasVowel(w, len(w)-1) {
		w[len(w)-1] = 'i'
	}

	// Step 2: double suffixes (dispatched by final byte).
	if len(w) >= 4 {
		w = enApplyStep2(w)
	}

	// Step 3: -icate, -ative, -alize, -iciti, -ical, -ful, -ness (dispatched by final byte).
	if len(w) >= 4 {
		w = enApplyStep3(w)
	}

	// Step 4: derivational suffixes in m > 1 (dispatched by final byte).
	if len(w) >= 4 {
		w = enApplyStep4(w)
	}

	// Step 5a: trailing -e.
	if len(w) > 1 && w[len(w)-1] == 'e' {
		stem := len(w) - 1
		m := enMeasure(w, stem)
		if m > 1 || (m == 1 && !enCVC(w, stem)) {
			w = w[:stem]
		}
	}

	// Step 5b: -ll -> -l when m > 1.
	if len(w) > 2 && w[len(w)-1] == 'l' && w[len(w)-2] == 'l' && enMeasure(w, len(w)) > 1 {
		w = w[:len(w)-1]
	}

	return w
}

func enTryReplaceM0(w []byte, suf, repl string) ([]byte, bool) {
	if !hasSuffixStr(w, suf) {
		return w, false
	}
	if enMeasure(w, len(w)-len(suf)) > 0 {
		return replaceSuffix(w, len(suf), repl), true
	}
	return w, true
}

func enTryStripM1(w []byte, suf string) ([]byte, bool) {
	if !hasSuffixStr(w, suf) {
		return w, false
	}
	if enMeasure(w, len(w)-len(suf)) > 1 {
		return w[:len(w)-len(suf)], true
	}
	return w, true
}

func enApplyStep2(w []byte) []byte {
	switch w[len(w)-1] {
	case 'l':
		if out, ok := enTryReplaceM0(w, "ational", "ate"); ok {
			return out
		}
		out, _ := enTryReplaceM0(w, "tional", "tion")
		return out
	case 'i':
		if out, ok := enTryReplaceM0(w, "enci", "ence"); ok {
			return out
		}
		if out, ok := enTryReplaceM0(w, "anci", "ance"); ok {
			return out
		}
		if out, ok := enTryReplaceM0(w, "bli", "ble"); ok {
			return out
		}
		if out, ok := enTryReplaceM0(w, "alli", "al"); ok {
			return out
		}
		if out, ok := enTryReplaceM0(w, "entli", "ent"); ok {
			return out
		}
		if out, ok := enTryReplaceM0(w, "eli", "e"); ok {
			return out
		}
		if out, ok := enTryReplaceM0(w, "ousli", "ous"); ok {
			return out
		}
		if out, ok := enTryReplaceM0(w, "aliti", "al"); ok {
			return out
		}
		if out, ok := enTryReplaceM0(w, "iviti", "ive"); ok {
			return out
		}
		if out, ok := enTryReplaceM0(w, "biliti", "ble"); ok {
			return out
		}
		out, _ := enTryReplaceM0(w, "logi", "log")
		return out
	case 'r':
		if out, ok := enTryReplaceM0(w, "izer", "ize"); ok {
			return out
		}
		out, _ := enTryReplaceM0(w, "ator", "ate")
		return out
	case 'n':
		if out, ok := enTryReplaceM0(w, "ization", "ize"); ok {
			return out
		}
		out, _ := enTryReplaceM0(w, "ation", "ate")
		return out
	case 'm':
		out, _ := enTryReplaceM0(w, "alism", "al")
		return out
	case 's':
		if out, ok := enTryReplaceM0(w, "iveness", "ive"); ok {
			return out
		}
		if out, ok := enTryReplaceM0(w, "fulness", "ful"); ok {
			return out
		}
		out, _ := enTryReplaceM0(w, "ousness", "ous")
		return out
	default:
		return w
	}
}

func enApplyStep3(w []byte) []byte {
	switch w[len(w)-1] {
	case 'e':
		if out, ok := enTryReplaceM0(w, "icate", "ic"); ok {
			return out
		}
		if out, ok := enTryReplaceM0(w, "ative", ""); ok {
			return out
		}
		out, _ := enTryReplaceM0(w, "alize", "al")
		return out
	case 'i':
		out, _ := enTryReplaceM0(w, "iciti", "ic")
		return out
	case 'l':
		if out, ok := enTryReplaceM0(w, "ical", "ic"); ok {
			return out
		}
		out, _ := enTryReplaceM0(w, "ful", "")
		return out
	case 's':
		out, _ := enTryReplaceM0(w, "ness", "")
		return out
	default:
		return w
	}
}

func enApplyStep4(w []byte) []byte {
	switch w[len(w)-1] {
	case 'n':
		if hasSuffixStr(w, "ion") {
			stem := len(w) - 3
			if stem > 0 && (w[stem-1] == 's' || w[stem-1] == 't') && enMeasure(w, stem) > 1 {
				return w[:stem]
			}
		}
		return w
	case 'l':
		out, _ := enTryStripM1(w, "al")
		return out
	case 'e':
		if out, ok := enTryStripM1(w, "ance"); ok {
			return out
		}
		if out, ok := enTryStripM1(w, "ence"); ok {
			return out
		}
		if out, ok := enTryStripM1(w, "able"); ok {
			return out
		}
		if out, ok := enTryStripM1(w, "ible"); ok {
			return out
		}
		if out, ok := enTryStripM1(w, "ate"); ok {
			return out
		}
		if out, ok := enTryStripM1(w, "ive"); ok {
			return out
		}
		out, _ := enTryStripM1(w, "ize")
		return out
	case 'r':
		out, _ := enTryStripM1(w, "er")
		return out
	case 'c':
		out, _ := enTryStripM1(w, "ic")
		return out
	case 't':
		if out, ok := enTryStripM1(w, "ant"); ok {
			return out
		}
		if out, ok := enTryStripM1(w, "ement"); ok {
			return out
		}
		if out, ok := enTryStripM1(w, "ment"); ok {
			return out
		}
		out, _ := enTryStripM1(w, "ent")
		return out
	case 'u':
		out, _ := enTryStripM1(w, "ou")
		return out
	case 'm':
		out, _ := enTryStripM1(w, "ism")
		return out
	case 'i':
		out, _ := enTryStripM1(w, "iti")
		return out
	case 's':
		out, _ := enTryStripM1(w, "ous")
		return out
	default:
		return w
	}
}
