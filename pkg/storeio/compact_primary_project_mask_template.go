package storeio

import (
	"github.com/thesyncim/vibecodec/compactprimary"
	"github.com/thesyncim/vibejson/x/byteview"
)

type maskProjectMember = compactprimary.MaskProjectMember
type maskShapeTemplate = compactprimary.MaskShapeTemplate

func lookupMaskTemplateCache(cache []maskShapeTemplate, next *int, tpl *compactPrimaryTemplateView) int {
	cp := toCPTemplateView(*tpl)
	return compactprimary.LookupMaskTemplateCache(cache, next, &cp)
}

func (sc *MaskProjectScratch) resolveShapeTemplate(entry *compactPrimaryShapeView, projKeys []string) int {
	idx := lookupMaskTemplateCache(sc.cache[:], &sc.cacheNext, &entry.template)
	if idx < 0 {
		return -1
	}
	c := &sc.cache[idx]
	subMatch := c.SubValid && c.SubCount == len(sc.subfields)
	if subMatch {
		for i, sf := range sc.subfields {
			if c.SubSpecs[i] != sf {
				subMatch = false
				break
			}
		}
	}
	if subMatch && c.ProjValid && c.ProjCount == len(projKeys) {
		match := true
		for i, k := range projKeys {
			if c.ProjKeys[i] != k {
				match = false
				break
			}
		}
		if match {
			return idx
		}
	}
	maxHole := -1
	clear(c.Needed[:min(c.Holes, len(c.Needed))])
	clear(c.SubKind[:min(len(projKeys), len(c.SubKind))])
	for i, pk := range projKeys {
		mi := -1
		subKey := ""
		for _, sf := range sc.subfields {
			if sf.ColIdx == i {
				subKey = sf.SubKey
				break
			}
		}
		for m := 0; m < c.MemberCount; m++ {
			k := byteview.String(c.KeyArena[c.Members[m].KeyStart:c.Members[m].KeyEnd])
			if k == pk {
				mi = m
				mem := &c.Members[m]
				if subKey != "" && !mem.IsDirect {
					sk, cv, sh := compactprimary.ResolveTemplateSubfield(c.Static, c.Ends, mem, subKey)
					if sk == compactprimary.MaskSubConst && cv.Kind == compactprimary.PointRaw {
						sk = compactprimary.MaskSubNone
					}
					if sk != maskSubNone {
						c.SubKind[i] = sk
						c.SubConst[i] = cv
						c.SubHole[i] = sh
						if sk == maskSubDirectHole {
							hi := int(sh)
							if hi < len(c.Needed) {
								c.Needed[hi] = 1
							}
							if hi > maxHole {
								maxHole = hi
							}
						}
						break
					}
				}
				for h := int(mem.HoleStart); h < int(mem.HoleEnd); h++ {
					if h < len(c.Needed) {
						c.Needed[h] = 1
					}
				}
				if int(mem.HoleEnd)-1 > maxHole {
					maxHole = int(mem.HoleEnd) - 1
				}
				break
			}
		}
		c.ProjMembers[i] = mi
		c.ProjKeys[i] = pk
	}
	c.ProjCount = len(projKeys)
	c.SubCount = len(sc.subfields)
	copy(c.SubSpecs[:], sc.subfields)
	c.SubValid = true
	c.MaxHole = maxHole
	c.ProjValid = true
	return idx
}

func skipMaskWS(b []byte, i int) int {
	return compactprimary.SkipJSONWS(b, i)
}
