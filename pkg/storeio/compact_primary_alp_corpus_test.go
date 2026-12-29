package storeio

import (
	"math"
	"math/rand"
	"strconv"
)

func makeALPCorpora(n int) map[string]struct {
	floats   []float64
	decimals [][]byte
	lo, hi   float64
	decLo    ALPDecimal
	decHi    ALPDecimal
} {
	out := make(map[string]struct {
		floats   []float64
		decimals [][]byte
		lo, hi   float64
		decLo    ALPDecimal
		decHi    ALPDecimal
	})

	// 1. prices_2dp: typical e-commerce prices (19.99, 100.00, 0.49..999.99)
	{
		rng := rand.New(rand.NewSource(11))
		fs := make([]float64, n)
		ds := make([][]byte, n)
		for i := range n {
			cents := int64(50 + rng.Intn(99950))
			ds[i] = formatCanonicalDecimal(nil, cents, 2)
			f, _ := strconv.ParseFloat(string(ds[i]), 64)
			fs[i] = f
		}
		out["prices_2dp"] = struct {
			floats   []float64
			decimals [][]byte
			lo, hi   float64
			decLo    ALPDecimal
			decHi    ALPDecimal
		}{fs, ds, 100.0, 250.0, ALPDecimal{Mant: 10000, Scale: 2}, ALPDecimal{Mant: 25000, Scale: 2}}
	}

	// 2. geo_lat_6dp: GPS latitude cluster around San Francisco (37.700000..37.820000)
	{
		rng := rand.New(rand.NewSource(22))
		fs := make([]float64, n)
		ds := make([][]byte, n)
		for i := range n {
			micro := int64(37_700_000 + rng.Intn(120_000))
			ds[i] = formatCanonicalDecimal(nil, micro, 6)
			f, _ := strconv.ParseFloat(string(ds[i]), 64)
			fs[i] = f
		}
		out["geo_lat_6dp"] = struct {
			floats   []float64
			decimals [][]byte
			lo, hi   float64
			decLo    ALPDecimal
			decHi    ALPDecimal
		}{fs, ds, 37.74, 37.78, ALPDecimal{Mant: 37_740_000, Scale: 6}, ALPDecimal{Mant: 37_780_000, Scale: 6}}
	}

	// 3. cpu_pct_1dp: CPU utilization 0.0..100.0
	{
		rng := rand.New(rand.NewSource(33))
		fs := make([]float64, n)
		ds := make([][]byte, n)
		for i := range n {
			tenths := int64(rng.Intn(1001))
			ds[i] = formatCanonicalDecimal(nil, tenths, 1)
			f, _ := strconv.ParseFloat(string(ds[i]), 64)
			fs[i] = f
		}
		out["cpu_pct_1dp"] = struct {
			floats   []float64
			decimals [][]byte
			lo, hi   float64
			decLo    ALPDecimal
			decHi    ALPDecimal
		}{fs, ds, 25.0, 50.0, ALPDecimal{Mant: 250, Scale: 1}, ALPDecimal{Mant: 500, Scale: 1}}
	}

	// 4. sensor_monotonic_3dp: slowly drifting temperature/pressure telemetry
	{
		rng := rand.New(rand.NewSource(44))
		fs := make([]float64, n)
		ds := make([][]byte, n)
		milli := int64(21_500)
		for i := range n {
			milli += int64(rng.Intn(11) - 4)
			ds[i] = formatCanonicalDecimal(nil, milli, 3)
			f, _ := strconv.ParseFloat(string(ds[i]), 64)
			fs[i] = f
		}
		out["sensor_monotonic_3dp"] = struct {
			floats   []float64
			decimals [][]byte
			lo, hi   float64
			decLo    ALPDecimal
			decHi    ALPDecimal
		}{fs, ds, 22.0, 26.0, ALPDecimal{Mant: 22000, Scale: 3}, ALPDecimal{Mant: 26000, Scale: 3}}
	}

	// 5. mixed_sci_exceptions: 95% 2dp prices + 5% scientific notation / -0.00 / trailing zeros
	{
		rng := rand.New(rand.NewSource(55))
		fs := make([]float64, n)
		ds := make([][]byte, n)
		specials := []string{"1.5e-4", "19.990", "-0.00", "2.5E+3", "0.0001"}
		for i := range n {
			if i%20 == 7 {
				s := specials[(i/20)%len(specials)]
				ds[i] = []byte(s)
				f, _ := strconv.ParseFloat(s, 64)
				fs[i] = f
			} else {
				cents := int64(-5000 + rng.Intn(50000))
				if cents == 0 {
					cents = 1
				}
				ds[i] = formatCanonicalDecimal(nil, cents, 2)
				f, _ := strconv.ParseFloat(string(ds[i]), 64)
				fs[i] = f
			}
		}
		out["mixed_sci_exceptions"] = struct {
			floats   []float64
			decimals [][]byte
			lo, hi   float64
			decLo    ALPDecimal
			decHi    ALPDecimal
		}{fs, ds, 10.0, 100.0, ALPDecimal{Mant: 1000, Scale: 2}, ALPDecimal{Mant: 10000, Scale: 2}}
	}

	// 6. random_ieee754: high-entropy random floats (must fall back cleanly to raw)
	{
		rng := rand.New(rand.NewSource(66))
		fs := make([]float64, n)
		ds := make([][]byte, n)
		for i := range n {
			b := rng.Uint64()
			f := math.Float64frombits(b)
			if math.IsNaN(f) || math.IsInf(f, 0) {
				f = rng.NormFloat64() * 1e6
			}
			fs[i] = f
			ds[i] = strconv.AppendFloat(nil, f, 'g', -1, 64)
		}
		out["random_ieee754"] = struct {
			floats   []float64
			decimals [][]byte
			lo, hi   float64
			decLo    ALPDecimal
			decHi    ALPDecimal
		}{fs, ds, -1000.0, 1000.0, ALPDecimal{Mant: -1000, Scale: 0}, ALPDecimal{Mant: 1000, Scale: 0}}
	}

	return out
}
