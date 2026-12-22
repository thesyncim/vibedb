//go:build !(go1.27 && !go1.28 && goexperiment.simd && (arm64 || amd64))

package pgdump

var (
	findTabOrSlashImpl       = findTabOrSlashScalar
	findJSONEscapeImpl       = findJSONEscapeScalar
	findQuoteOrSlashImpl     = findQuoteOrSlashScalar
	findCommentSpecialImpl   = findCommentSpecialScalar
	findSQLNormalSpecialImpl = findSQLNormalSpecialScalar
)
