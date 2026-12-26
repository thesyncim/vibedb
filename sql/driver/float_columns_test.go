package driver

import (
	"math"
	"strconv"
	"testing"
)

// TestFloatColumnSpelling writes numbers to float8 columns on every INSERT and
// UPDATE path and expects the text PostgreSQL 16 gives for them.
func TestFloatColumnSpelling(t *testing.T) {
	db := openTestDB(t)
	if _, err := db.Exec(`CREATE TABLE f (id INTEGER PRIMARY KEY, v DOUBLE PRECISION)`); err != nil {
		t.Fatal(err)
	}
	check := func(id int, wrote, want string) {
		t.Helper()
		var got string
		if err := db.QueryRow(`SELECT v::text FROM f WHERE id = ?`, id).Scan(&got); err != nil || got != want {
			t.Errorf("%s: got %q (%v), want %q", wrote, got, err, want)
		}
	}
	id := 0
	for _, c := range []struct{ literal, want string }{
		{"1.00", "1"}, {"0.3750", "0.375"}, {"1e3", "1000"}, {"0", "0"}, {"0.0", "0"},
		{"100000000000000000000", "1e+20"}, {"1000000000000000", "1e+15"}, {"-1000000000000000", "-1e+15"},
		{"999999999999999", "999999999999999"}, {"0.0001", "0.0001"}, {"0.00001", "1e-05"},
		{"0.1234567890123456789", "0.12345678901234568"}, {"-2.50", "-2.5"}, {"1.5E-300", "1.5e-300"},
		{"' 1.50 '", "1.5"}, {"'1e3'", "1000"}, {"12345678901234567890", "1.2345678901234567e+19"},
	} {
		id++
		if _, err := db.Exec(`INSERT INTO f (id, v) VALUES (` + strconv.Itoa(id) + `, ` + c.literal + `)`); err != nil {
			t.Errorf("insert %s: %v", c.literal, err)
			continue
		}
		check(id, "insert "+c.literal, c.want)
		if _, err := db.Exec(`UPDATE f SET v = NULL WHERE id = ?`, id); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(`UPDATE f SET v = ` + c.literal + ` WHERE id = ` + strconv.Itoa(id)); err != nil {
			t.Errorf("update %s: %v", c.literal, err)
			continue
		}
		check(id, "update "+c.literal, c.want)
	}
	for _, c := range []struct {
		arg  any
		want string
	}{
		{1.0, "1"}, {1e20, "1e+20"}, {1e15, "1e+15"}, {0.00001, "1e-05"}, {int64(1_000_000_000_000_000), "1e+15"},
		{int64(7), "7"}, {math.Copysign(0, -1), "0"}, {"2.50", "2.5"},
	} {
		id++
		if _, err := db.Exec(`INSERT INTO f (id, v) VALUES (?, ?)`, id, c.arg); err != nil {
			t.Errorf("insert %v: %v", c.arg, err)
			continue
		}
		check(id, "parameter", c.want)
	}
	for _, bad := range []string{"1e400", "'1e400'", "'1e-400'", "'x'", "'1_0'", "''", "'0x1F'"} {
		if _, err := db.Exec(`INSERT INTO f (id, v) VALUES (1000, ` + bad + `)`); err == nil && bad != "'0x1F'" {
			t.Errorf("INSERT of %s succeeded", bad)
		}
	}
}
