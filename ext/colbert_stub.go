//go:build nocolbert

package ext

// defaultRRFK matches internal/hybrid.DefaultRRFK without importing
// internal/hybrid or internal/colbert when built with -tags nocolbert.
const defaultRRFK = 60.0

func evalColBERTMaxSim(dst []byte, _ []Arg) ([]byte, Kind, bool, error) {
	return dst, KindNull, false, errInvalidArg("colbert_maxsim is disabled in builds with -tags nocolbert")
}
