package pginput

import "github.com/thesyncim/vibedb/internal/textscan"

func parse2Digits(s string) int {
	_ = s[1]
	a, b := s[0]-'0', s[1]-'0'
	if a > 9 || b > 9 {
		return -1
	}
	return int(a)*10 + int(b)
}

func parse4Digits(s string) int {
	v, ok := swarParse4Digits(loadU32LE(s, 0))
	if !ok {
		return -1
	}
	return v
}

func finishISOClock(dt *dateTime, hh, mm, ss int, rest string) bool {
	var frac int64
	if len(rest) > 0 && rest[0] == '.' {
		if len(rest) >= 7 && (len(rest) == 7 || !textscan.IsDigit(rest[7])) {
			hi := parse4Digits(rest[1:5])
			lo := parse2Digits(rest[5:7])
			if hi < 0 || lo < 0 {
				return false
			}
			frac = int64(hi*100 + lo)
			rest = rest[7:]
		} else {
			i := 1
			fracDigits := 0
			roundUp := false
			for i < len(rest) && textscan.IsDigit(rest[i]) {
				if fracDigits < 6 {
					frac = frac*10 + int64(rest[i]-'0')
					fracDigits++
				} else if fracDigits == 6 {
					roundUp = rest[i] >= '5'
					fracDigits++
				}
				i++
			}
			if i == 1 {
				return false
			}
			for fracDigits < 6 {
				frac *= 10
				fracDigits++
			}
			if roundUp {
				frac++
			}
			rest = rest[i:]
		}
	}
	if err := dt.setClock(hh, mm, ss, frac); err != nil {
		return false
	}
	if rest == "" {
		return true
	}
	if len(rest) == 1 && (rest[0] == 'Z' || rest[0] == 'z') {
		dt.hasZone = true
		return true
	}
	if rest[0] != '+' && rest[0] != '-' {
		return false
	}
	z, err := parseZoneOffset(rest)
	if err != nil {
		return false
	}
	dt.hasZone, dt.zone = true, z
	return true
}

func decodeISOTimeFast(s string) (dateTime, bool) {
	var dt dateTime
	if len(s) < 8 || s[2] != ':' || s[5] != ':' {
		return dt, false
	}
	hh, mm, ss := parse2Digits(s[:2]), parse2Digits(s[3:5]), parse2Digits(s[6:8])
	if hh < 0 || mm < 0 || ss < 0 {
		return dt, false
	}
	if !finishISOClock(&dt, hh, mm, ss, s[8:]) {
		return dateTime{}, false
	}
	return dt, true
}

func decodeISOFast(s string) (dateTime, bool) {
	var dt dateTime
	if len(s) < 10 || s[4] != '-' || s[7] != '-' {
		return dt, false
	}
	y, m, d := parse4Digits(s[:4]), parse2Digits(s[5:7]), parse2Digits(s[8:10])
	if y < 0 || m < 0 || d < 0 {
		return dt, false
	}
	dt.hasDate, dt.year, dt.month, dt.day, dt.yearDigits = true, y, m, d, 4
	if len(s) == 10 {
		return dt, true
	}
	if len(s) < 19 || (s[10] != ' ' && s[10] != 'T' && s[10] != 't') || s[13] != ':' || s[16] != ':' {
		return dt, false
	}
	hh, mm, ss := parse2Digits(s[11:13]), parse2Digits(s[14:16]), parse2Digits(s[17:19])
	if hh < 0 || mm < 0 || ss < 0 {
		return dt, false
	}
	if !finishISOClock(&dt, hh, mm, ss, s[19:]) {
		return dateTime{}, false
	}
	return dt, true
}
