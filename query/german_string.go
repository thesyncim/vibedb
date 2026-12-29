package query

import "github.com/thesyncim/vibekit/germanstr"

const germanInlineLimit = 12

type germanString = germanstr.GermanString

func makeGermanString(src []byte, arena *[]byte, arenaTag uint32) (germanString, bool) {
	return germanstr.Make(src, arena, arenaTag)
}

func newGermanStringInline(src []byte) (germanString, bool) {
	return germanstr.NewInline(src)
}

func newGermanStringHeader(src []byte) (germanString, bool) {
	return germanstr.NewHeader(src)
}

func compareGermanHeader(a, b germanString, rawA, rawB []byte) int {
	return germanstr.CompareHeader(a, b, rawA, rawB)
}

func equalGermanHeader(a, b germanString, rawA, rawB []byte) bool {
	return germanstr.EqualHeader(a, b, rawA, rawB)
}

func bytesEqual4(a, b []byte) bool {
	return germanstr.BytesEqual4(a, b)
}

func bytesHasPrefix4(s, pfx []byte) bool {
	return germanstr.BytesHasPrefix4(s, pfx)
}

func bytesHasSuffix4(s, sfx []byte) bool {
	return germanstr.BytesHasSuffix4(s, sfx)
}
