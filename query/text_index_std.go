package query

import "github.com/thesyncim/vibekit/germanstr"

func textIndex(text, needle []byte) int {
	return germanstr.TextIndex(text, needle)
}
