//go:build !(go1.27 && !go1.28 && goexperiment.simd && (arm64 || amd64))

package replication

func scanJSONStringEnd(src []byte, start int) int {
	return scanJSONStringEndScalar(src, start)
}
