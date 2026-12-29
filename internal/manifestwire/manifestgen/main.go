// Command manifestgen emits append-only codecs for the supervisor's cold
// bootstrap path. Only simple local structs use generated field access.
// External types retain their own canonical wire encoders.
package main

import (
	"bytes"
	"fmt"
	"go/ast"
	"go/format"
	"go/parser"
	"go/token"
	"os"
	"reflect"
	"strconv"
	"strings"

	"github.com/thesyncim/vibekit/bytemap"
)

type generator struct {
	bytes.Buffer
	structs      bytemap.Table[*ast.StructType]
	aliases      bytemap.Table[string]
	localAliases bytemap.Table[string]
	external     bytemap.Table[bool]
	inExternal   bool
	queue        []string
	emitted      bytemap.Set
}

func (g *generator) resolveType(name string) string {
	if g.inExternal {
		if local, ok := g.localAliases.GetString(name); ok {
			return local
		}
	}
	return name
}

func encoderName(name string) string { return "appendWire" + strings.ToUpper(name[:1]) + name[1:] }

func (g *generator) field(expr ast.Expr, path, key string, omit bool) {
	guard := ""
	emit := func(s string, args ...any) { fmt.Fprintf(&g.Buffer, s+"\n", args...) }
	switch t := expr.(type) {
	case *ast.Ident:
		switch t.Name {
		case "string":
			guard = path + `!=""`
		case "bool":
			guard = path
		default:
			guard = path + "!=0"
		}
	case *ast.ArrayType:
		if t.Len == nil {
			guard = "len(" + path + ")!=0"
		} else {
			omit = false
		}
	case *ast.StarExpr:
		guard = path + "!=nil"
	}
	if omit {
		if guard == "" {
			panic("unsupported omission: " + path)
		}
		emit("if %s {", guard)
	}
	literal := strconv.Quote(key) + ":"
	switch t := expr.(type) {
	case *ast.Ident:
		switch t.Name {
		case "string":
			emit("w.Str(%q,%s)", literal, path)
		case "bool":
			emit("w.Boolean(%q,%s)", literal, path)
		case "IndexFlags", "IndexLifecycle", "uint8", "byte", "uint16", "uint32", "uint64":
			emit("w.Number(%q,uint64(%s))", literal, path)
		case "int", "int64":
			emit("w.Integer(%q,int64(%s))", literal, path)
		default:
			name := g.resolveType(t.Name)
			lookup := name
			if alias, ok := g.aliases.GetString(name); ok {
				lookup = alias
			}
			if st, ok := g.structs.GetString(lookup); !ok || st == nil {
				panic("unsupported: " + t.Name)
			}
			g.queue = append(g.queue, name)
			emit("w.Key(%q);%s(w,&%s)", literal, encoderName(name), path)
		}
	case *ast.StarExpr:
		if !omit {
			panic("nullable field requires omitempty: " + path)
		}
		name := g.resolveType(t.X.(*ast.Ident).Name)
		g.queue = append(g.queue, name)
		emit("w.Key(%q);%s(w,%s)", literal, encoderName(name), path)
	case *ast.SelectorExpr:
		emit("w.Key(%q);manifestwire.External(w,&%s)", literal, path)
	case *ast.ArrayType:
		var encoder string
		switch e := t.Elt.(type) {
		case *ast.Ident:
			switch e.Name {
			case "byte":
				if t.Len == nil {
					emit("w.Key(%q);manifestwire.External(w,&%s)", literal, path)
					break
				}
				encoder = "manifestwire.Byte"
			case "string":
				encoder = "manifestwire.String"
			case "uint64":
				encoder = "manifestwire.Uint64"
			default:
				name := g.resolveType(e.Name)
				g.queue = append(g.queue, name)
				encoder = encoderName(name)
			}
		case *ast.SelectorExpr:
			encoder = "manifestwire.External"
		default:
			panic("unsupported list: " + path)
		}
		if encoder != "" {
			emit("manifestwire.List(w,%q,%s[:],%s)", literal, path, encoder)
		}
	default:
		panic("unsupported field: " + path)
	}
	if omit {
		emit("}")
	}
}

type target struct{ name, dir, pkg, output, buildTag, roots, files string }

var targets = []target{
	{"bootstrap", "cmd/vibedb", "main", "cluster_dev_wire_generated.go", "!norepl", "devPrepareNodeManifest devReplicaControlManifest devClusterManifest devPolicy devTableInventory devCatalogGenesisPlan", "cluster_dev.go cluster_dev_types.go cluster_dev_node.go cluster_dev_tables.go cluster_dev_catalog_genesis.go ../internal/rf3spec/rf3spec.go"},
	{"catalog", "gateway", "gateway", "catalog_wire_generated.go", "", "persistedCatalog", "catalog.go replicated_table.go replicated_table_retirement.go replicated_catalog.go replicated_catalog_persist.go replicated_request_ledger_catalog.go replicated_split_origin.go"},
}

func lookupTarget(name string) (target, bool) {
	for _, t := range targets {
		if t.name == name {
			return t, true
		}
	}
	return target{}, false
}

func generate(t target) []byte {
	g := generator{queue: strings.Fields(t.roots)}
	for _, file := range strings.Fields(t.files) {
		isExt := strings.HasPrefix(file, "../")
		src, err := parser.ParseFile(token.NewFileSet(), file, nil, 0)
		if err != nil {
			panic(err)
		}
		ast.Inspect(src, func(node ast.Node) bool {
			if t, ok := node.(*ast.TypeSpec); ok {
				switch typ := t.Type.(type) {
				case *ast.StructType:
					g.structs.PutString(t.Name.Name, typ)
					if isExt {
						g.external.PutString(t.Name.Name, true)
					}
				case *ast.SelectorExpr:
					g.aliases.PutString(t.Name.Name, typ.Sel.Name)
					if !isExt {
						if _, ok := g.localAliases.GetString(typ.Sel.Name); !ok {
							g.localAliases.PutString(typ.Sel.Name, t.Name.Name)
						}
					}
				}
			}
			return true
		})
	}
	if t.buildTag != "" {
		fmt.Fprintf(&g.Buffer, "//go:build %s\n\n", t.buildTag)
	}
	fmt.Fprintf(&g.Buffer, "// Code generated by manifestgen. DO NOT EDIT.\npackage %s\nimport \"github.com/thesyncim/vibedb/internal/manifestwire\"\n", t.pkg)
	for len(g.queue) > 0 {
		name := g.queue[0]
		g.queue = g.queue[1:]
		if !g.emitted.AddString(name) {
			continue
		}
		lookup := name
		if alias, ok := g.aliases.GetString(name); ok {
			lookup = alias
		}
		st, ok := g.structs.GetString(lookup)
		if !ok || st == nil {
			panic("missing struct: " + name)
		}
		g.inExternal, _ = g.external.GetString(lookup)
		fmt.Fprintf(&g.Buffer, "func %s(w *manifestwire.Writer,x *%s){w.Raw(\"{\")\n", encoderName(name), name)
		for _, f := range st.Fields.List {
			if len(f.Names) != 1 {
				panic("embedded or grouped field in " + name)
			}
			id := f.Names[0]
			if !id.IsExported() {
				continue
			}
			tag, err := strconv.Unquote(f.Tag.Value)
			if err != nil {
				panic(err)
			}
			key, option, _ := strings.Cut(reflect.StructTag(tag).Get("json"), ",")
			if key == "" || key == "-" || option != "" && option != "omitempty" {
				panic("unsupported tag: " + tag)
			}
			g.field(f.Type, "x."+id.Name, key, option != "")
		}
		g.WriteString("w.Raw(\"}\")}\n")
	}
	raw, err := format.Source(g.Bytes())
	if err != nil {
		panic(err)
	}
	return raw
}

func main() {
	t, ok := lookupTarget(os.Args[1])
	if !ok {
		panic("unknown manifest target")
	}
	if err := os.WriteFile(t.output, generate(t), 0644); err != nil {
		panic(err)
	}
}
