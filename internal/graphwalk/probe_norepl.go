//go:build norepl || nograph

package graphwalk

import "errors"

// ErrPage reports a malformed graph page or route payload.
var ErrPage = errors.New("vibedb: malformed graph page")
