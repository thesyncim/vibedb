//go:build !goexperiment.simd || (!arm64 && !amd64)

package query

func countInt64Order(vals []int64, op Op, target int64) int64 {
	return countInt64OrderScalar(vals, op, target)
}

func countInt64Interval(vals []int64, lower, upper int64, upperUnbounded bool) int64 {
	return countInt64IntervalScalar(vals, lower, upper, upperUnbounded)
}
