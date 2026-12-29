package query

import (
	"strings"

	"github.com/thesyncim/vibedb-ext/jsonpath"
	"github.com/thesyncim/vibejson"
)

type compiledPath struct {
	single   bool
	topLevel bool
	name     string
	spec     string
	key      vibejson.CompiledKey
	pointer  vibejson.CompiledPointer
	join     int
}

const joinPathOuter = jsonpath.JoinPathOuter

func compilePath(spec string) (compiledPath, error) {
	cp, err := jsonpath.CompilePath(spec)
	if err != nil {
		return compiledPath{}, err
	}
	return compiledPath{
		single:   cp.Single(),
		topLevel: cp.TopLevel(),
		name:     cp.Name(),
		spec:     cp.Spec(),
		key:      cp.Key(),
		pointer:  cp.Pointer(),
		join:     cp.JoinSlot(),
	}, nil
}

func rawTopLevelPointerName(spec string) (string, bool) {
	return jsonpath.RawTopLevelPointerName(spec)
}

func (p compiledPath) pointerForStore() vibejson.CompiledPointer { return p.pointer }

func (p compiledPath) indexPath() string { return p.pointer.String() }

func pointerFromDotted(spec string) string { return jsonpath.PointerFromDotted(spec) }

func writeEscapedPointerSegment(b *strings.Builder, seg string) {
	jsonpath.WriteEscapedPointerSegment(b, seg)
}

func appendEscapedPointerSegment(dst []byte, seg string) []byte {
	return jsonpath.AppendEscapedPointerSegment(dst, seg)
}
