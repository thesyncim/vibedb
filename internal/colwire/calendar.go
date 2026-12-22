package colwire

// Digits that spell a date or a time count strangely: 2024-01-31T23:59:59 and
// the second after it differ by 8,870,764,041 as digits. A template chunk whose
// digits begin with YYYYMMDDhhmmss, or are exactly YYYYMMDD, may therefore
// travel as seconds or days since 1970-01-01, with any digits after the seconds
// kept below them.

const (
	dateDigits  = 8
	clockDigits = 14
)

// calendar converts between the digits of one chunk and its linear count.
type calendar struct {
	unit  int64 // 10^(digits after the seconds)
	dates bool
	// The last date seen, as YYYYMMDD and in days; neighbours share it.
	date, day int64
}

// newCalendar returns the calendar of chunks of the given number of digits.
func newCalendar(digits int) (c calendar, ok bool) {
	c = calendar{unit: 1, dates: digits == dateDigits, date: 19700101}
	if !c.dates && digits >= clockDigits {
		c.unit = int64(powers10[digits-clockDigits])
	}
	return c, c.dates || digits >= clockDigits
}

// linear returns the count for digits v, or false when they are not a date.
func (c *calendar) linear(v int64) (int64, bool) {
	if c.dates {
		ok := c.setDate(v)
		return c.day, ok
	}
	fraction := v % c.unit
	v /= c.unit
	date, clock := v/1e6, v%1e6
	h, m, s := clock/1e4, clock/100%100, clock%100
	if h > 23 || m > 59 || s > 59 || date != c.date && !c.setDate(date) {
		return 0, false
	}
	return (c.day*86400+h*3600+m*60+s)*c.unit + fraction, true
}

// digits is the inverse of linear. It returns false for a count outside the
// years 0 to 9999.
func (c *calendar) digits(n int64) (int64, bool) {
	if c.dates {
		ok := c.setDay(n)
		return c.date, ok
	}
	seconds, fraction := n/c.unit, n%c.unit
	if fraction < 0 {
		seconds, fraction = seconds-1, fraction+c.unit
	}
	day, clock := seconds/86400, seconds%86400
	if clock < 0 {
		day, clock = day-1, clock+86400
	}
	if day != c.day && !c.setDay(day) {
		return 0, false
	}
	return ((c.date*100+clock/3600)*1e4+clock/60%60*100+clock%60)*c.unit + fraction, true
}

// Days before 1970-01-01 of 0000-01-01 and after it of 9999-12-31.
const firstDay, lastDay = -719528, 2932896

func (c *calendar) setDate(date int64) bool {
	y, m, d := date/1e4, date/100%100, date%100
	if m < 1 || m > 12 || d < 1 || d > 31 || y > 9999 {
		return false
	}
	// Days from the civil date, with years that begin in March.
	day := d
	if m <= 2 {
		y--
		m += 12
	}
	y += 400 // keeps year 0 positive
	day += (153*(m-3)+2)/5 + 365*y + y/4 - y/100 + y/400 - 719469 - 146097
	old := *c
	if !c.setDay(day) || c.date != date { // 31 in a shorter month
		*c = old
		return false
	}
	return true
}

func (c *calendar) setDay(day int64) bool {
	if day < firstDay || day > lastDay {
		return false
	}
	z := day + 719468 + 146097
	era := z / 146097
	doe := z % 146097
	yoe := (doe - doe/1460 + doe/36524 - doe/146096) / 365
	doy := doe - (365*yoe + yoe/4 - yoe/100)
	mp := (5*doy + 2) / 153
	d := doy - (153*mp+2)/5 + 1
	m, y := mp+3, yoe+(era-1)*400
	if m > 12 {
		m -= 12
		y++
	}
	c.day, c.date = day, y*1e4+m*100+d
	return true
}

// linearize turns the digits in vals into counts when all of them are dates,
// and leaves vals alone when not.
func linearize(vals []int64, digits int) bool {
	c, ok := newCalendar(digits)
	if !ok {
		return false
	}
	for i, v := range vals {
		n, ok := c.linear(v)
		if !ok {
			for j, n := range vals[:i] {
				vals[j], _ = c.digits(n)
			}
			return false
		}
		vals[i] = n
	}
	return true
}
