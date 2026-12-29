package storeio

import "github.com/thesyncim/vibecodec/compactstream"

// A March-based four-year cycle ends with leap day. Gregorian centuries omit
// that final day except every 400 years; the era adjustment skips those three
// missing days before indexing this 2,922-byte read-only table.
var compactDateFourYear = func() (days [1461]uint16) {
	monthDays := [12]int{31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31}
	year, month, day := 0, 3, 1
	for i := range days {
		days[i] = uint16(year<<9 | month<<5 | day)
		limit := monthDays[month-1]
		if month == 2 && year%4 == 0 {
			limit++
		}
		day++
		if day > limit {
			day = 1
			month++
			if month > 12 {
				month = 1
				year++
			}
		}
	}
	return
}()

func appendCompactDate(dst []byte, ordinal int32) []byte {
	return compactstream.AppendCompactDate(dst, ordinal)
}
