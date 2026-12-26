package pginput

import (
	"errors"
	"testing"
)

// Expectations were taken from PostgreSQL 18 with IntervalStyle postgres.
func TestParseIntervalMatchesPostgreSQL(t *testing.T) {
	ok := map[string]string{
		"1 day 2 hours":                      "1 day 02:00:00",
		"1-2":                                "1 year 2 mons",
		"-1-2":                               "-1 years -2 mons",
		"P1Y2M3DT4H5M6S":                     "1 year 2 mons 3 days 04:05:06",
		"PT1.5H":                             "01:30:00",
		"P1.5Y":                              "1 year 6 mons",
		"P1W":                                "7 days",
		"P1.5M":                              "1 mon 15 days",
		"P1DT":                               "1 day",
		"PT":                                 "00:00:00",
		"P1Y1Y":                              "2 years",
		"PT1H1H":                             "02:00:00",
		"P1Y-2M":                             "10 mons",
		"PT-1.5S":                            "-00:00:01.5",
		"P0001-02-03T04:05:06":               "1 year 2 mons 3 days 04:05:06",
		"@ 1 day ago":                        "-1 days",
		"@1 day":                             "1 day",
		"1 day ago":                          "-1 days",
		"1 day -2 hours ago":                 "-1 days +02:00:00",
		"1.5 hour ago":                       "-01:30:00",
		"1:2:3.5 ago":                        "-01:02:03.5",
		"01:02:03":                           "01:02:03",
		"-01:02:03":                          "-01:02:03",
		"1:30":                               "01:30:00",
		"1:2.5":                              "00:01:02.5",
		"1.5 days":                           "1 day 12:00:00",
		"-1.5 days":                          "-1 days -12:00:00",
		"1.5 months":                         "1 mon 15 days",
		"1.7 mons":                           "1 mon 21 days",
		"-1.5 mons":                          "-1 mons -15 days",
		"0.5 mon":                            "15 days",
		"1.5 years":                          "1 year 6 mons",
		"0.1 years":                          "1 mon",
		"1.5 weeks":                          "10 days 12:00:00",
		"90 minutes":                         "01:30:00",
		"1 year 13 months":                   "2 years 1 mon",
		"1 year -1 mon":                      "11 mons",
		"-1 day +2 hours":                    "-1 days +02:00:00",
		"- 1 day":                            "-1 days",
		"+1 day":                             "1 day",
		"1 week":                             "7 days",
		"1 week 1 day":                       "8 days",
		"0":                                  "00:00:00",
		"1.5":                                "00:00:01.5",
		"-0.5 sec":                           "-00:00:00.5",
		"1day":                               "1 day",
		"1 d":                                "1 day",
		"10s":                                "00:00:10",
		"2 h 3 m":                            "02:03:00",
		"1 h 30 m 1":                         "01:30:01",
		"1 hour 30":                          "01:00:30",
		"2 days 1":                           "2 days 00:00:01",
		"1 2 hours":                          "1 day 02:00:00",
		"1 02:03":                            "1 day 02:03:00",
		"1 day 02:03":                        "1 day 02:03:00",
		"2 days 01:02":                       "2 days 01:02:00",
		"-1 2:03:04":                         "-1 days +02:03:04",
		"1-2 3 4:05:06":                      "1 year 2 mons 3 days 04:05:06",
		"1 mon":                              "1 mon",
		"3 mons":                             "3 mons",
		"1 decade":                           "10 years",
		"1 century":                          "100 years",
		"1 millennium":                       "1000 years",
		"1 mil":                              "1000 years",
		"1.234567891 sec":                    "00:00:01.234568",
		"100 ms":                             "00:00:00.1",
		"7 us":                               "00:00:00.000007",
		"5 us 3 ms":                          "00:00:00.003005",
		"25 hours":                           "25:00:00",
		"1 minute 61 seconds":                "00:02:01",
		"178000000 years":                    "178000000 years",
		"1 year 2 mons 3 days 04:05:06.5":    "1 year 2 mons 3 days 04:05:06.5",
		"-1 years -2 mons +3 days -04:05:06": "-1 years -2 mons +3 days -04:05:06",
		"1 day 1 hour 1 minute 1 second 1 millisecond 1 microsecond": "1 day 01:01:01.001001",
	}
	for in, want := range ok {
		iv, err := ParseInterval(in)
		if err != nil {
			t.Errorf("ParseInterval(%q): %v", in, err)
			continue
		}
		if got := string(AppendInterval(nil, iv)); got != want {
			t.Errorf("ParseInterval(%q) = %q, want %q", in, got, want)
		}
	}
	bad := map[string]*Error{
		"garbage": ErrDateTimeSyntax, "": ErrDateTimeSyntax, "1 2": ErrDateTimeSyntax,
		"1 day 1 day": ErrDateTimeSyntax, "1 fortnight": ErrDateTimeSyntax,
		"1 hour 01:02:03": ErrDateTimeSyntax, "ago": ErrDateTimeSyntax, "1 ago": ErrDateTimeSyntax,
		"P": ErrDateTimeSyntax, "1 days 2 day": ErrDateTimeSyntax, "1 microsecond 1 us": ErrDateTimeSyntax,
		"1 mons 1 mon": ErrDateTimeSyntax, "1 year ago 2 days": ErrDateTimeSyntax,
		"day": ErrDateTimeSyntax, "days 1": ErrDateTimeSyntax, "1 day hour": ErrDateTimeSyntax,
		"1.5 2": ErrDateTimeSyntax, "1 day 2 hours 3 days": ErrDateTimeSyntax,
		"01:02:03 1": ErrDateTimeSyntax, "1e3 sec": ErrDateTimeSyntax, "1 2 days": ErrDateTimeSyntax,
		"2147483648 days":                ErrIntervalRange,
		"9223372036854775807 days":       ErrIntervalRange,
		"2000000000000000000 weeks":      ErrIntervalRange,
		"1000000000000000000 years":      ErrIntervalRange,
		"2147483647 days 500 weeks":      ErrIntervalRange,
		"1000000000000000000 millennium": ErrIntervalRange,
	}
	for in, want := range bad {
		iv, err := ParseInterval(in)
		if !errors.Is(err, want) {
			t.Errorf("ParseInterval(%q) = %v, %v; want %s", in, AppendInterval(nil, iv), err, want.SQLState())
		}
	}
}
