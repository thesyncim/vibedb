package query

import "github.com/thesyncim/vibekit/qutil"

// Number is an exact JSON number spelling used by the programmatic plan API
// and SQL parameter binding.
type Number string

func (n Number) validate() error { return qutil.Number(n).Validate() }

func validJSONNumber(text string) bool { return qutil.ValidJSONNumber(text) }
