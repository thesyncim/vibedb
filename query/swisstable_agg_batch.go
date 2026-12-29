package query

func swissRowIsNull(bits []uint64, row int) bool {
	return bits != nil && (bits[row>>6]>>(uint(row)&63))&1 != 0
}

func swissAddNullAgg(hasNull *bool, agg *SwissAgg, vals []int64, row int, valNull bool) {
	*hasNull = true
	agg.Count++
	if valNull {
		return
	}
	v := vals[row]
	if agg.ValCount == 0 {
		agg.Sum, agg.Min, agg.Max = v, v, v
	} else {
		agg.Sum += v
		agg.Min = min(agg.Min, v)
		agg.Max = max(agg.Max, v)
	}
	agg.ValCount++
}
