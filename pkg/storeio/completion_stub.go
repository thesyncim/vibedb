//go:build !linux

package storeio

// completionErr reports a negative completion result. Non-Linux builds cannot
// receive a real ring completion; the helper exists so the internal selector
// compiles.
func completionErr(c Completion) error {
	if c.Result >= 0 {
		return nil
	}
	return ErrUnavailable
}

func ringSetupUnavailable(error) bool { return false }
