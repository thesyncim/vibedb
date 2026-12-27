package driver

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson/x/byteview"
)

func putCatalogRow(col *store.Table, seq int, doc []byte) error {
	_, err := col.Put(strconv.Itoa(seq), doc)
	return err
}

type pgJSONBuilder struct {
	buf []byte
}

func newPGJSONBuilder(buf []byte) pgJSONBuilder {
	return pgJSONBuilder{buf: buf[:0]}
}

func (b pgJSONBuilder) RawUnchecked(s string) pgJSONBuilder {
	b.buf = append(b.buf, s...)
	return b
}

func (b pgJSONBuilder) RawByteUnchecked(c byte) pgJSONBuilder {
	b.buf = append(b.buf, c)
	return b
}

func (b pgJSONBuilder) Int(v int64) pgJSONBuilder {
	b.buf = strconv.AppendInt(b.buf, v, 10)
	return b
}

func (b pgJSONBuilder) Float64(v float64) pgJSONBuilder {
	b.buf = strconv.AppendFloat(b.buf, v, 'g', -1, 64)
	return b
}

func (b pgJSONBuilder) Bool(v bool) pgJSONBuilder {
	b.buf = strconv.AppendBool(b.buf, v)
	return b
}

func (b pgJSONBuilder) String(s string) pgJSONBuilder {
	b.buf = appendDriverJSONString(b.buf, s)
	return b
}

func (b pgJSONBuilder) Bytes() []byte {
	return b.buf
}

func populatePGNamespace(col *store.Table) error {
	rows := []struct {
		oid  int64
		name string
	}{
		{pgNamespaceCatalogOID, "pg_catalog"},
		{pgNamespacePublicOID, "public"},
		{pgNamespaceInfoOID, "information_schema"},
	}
	var buf []byte
	for i, r := range rows {
		w := newPGJSONBuilder(buf[:0])
		w = w.RawUnchecked(`{"oid":`).Int(r.oid).
			RawUnchecked(`,"nspname":`).String(r.name).
			RawUnchecked(`,"nspowner":`).Int(pgSuperuserOID).
			RawUnchecked(`,"nspacl":null}`)
		buf = w.Bytes()
		if err := putCatalogRow(col, i+1, buf); err != nil {
			return err
		}
	}
	return nil
}

func populatePGType(col *store.Table) error {
	var buf []byte
	for i, t := range pgBuiltinTypes {
		w := newPGJSONBuilder(buf[:0])
		w = w.RawUnchecked(`{"oid":`).Int(t.oid).
			RawUnchecked(`,"typname":`).String(t.name).
			RawUnchecked(`,"typnamespace":`).Int(pgNamespaceCatalogOID).
			RawUnchecked(`,"typowner":`).Int(pgSuperuserOID).
			RawUnchecked(`,"typlen":`).Int(t.typlen).
			RawUnchecked(`,"typbyval":`).Bool(t.typbyval).
			RawUnchecked(`,"typtype":`).String(t.typtype).
			RawUnchecked(`,"typcategory":`).String(t.typcategory).
			RawUnchecked(`,"typisdefined":true,"typdelim":",","typrelid":0,"typelem":0,"typarray":`).Int(t.typarray).
			RawUnchecked(`,"typbasetype":0,"typtypmod":-1}`)
		buf = w.Bytes()
		if err := putCatalogRow(col, i+1, buf); err != nil {
			return err
		}
	}
	return nil
}

func populatePGClass(col *store.Table, snap *pgCatalogSnapshot) error {
	var buf []byte
	seq := 0
	emit := func(oid int64, relname, relkind string, relhasindex, relispopulated bool, relnatts, relchecks int, reltuples float64) error {
		seq++
		var relam int64
		switch relkind {
		case "r", "m":
			relam = 2 // heap
		case "i":
			relam = 403 // btree
		}
		w := newPGJSONBuilder(buf[:0])
		w = w.RawUnchecked(`{"oid":`).Int(oid).
			RawUnchecked(`,"relname":`).String(relname).
			RawUnchecked(`,"relnamespace":`).Int(pgNamespacePublicOID).
			RawUnchecked(`,"reltype":0,"relowner":`).Int(pgSuperuserOID).
			RawUnchecked(`,"relam":`).Int(relam).
			RawUnchecked(`,"relfilenode":`).Int(oid).
			RawUnchecked(`,"reltablespace":0,"relpages":0,"reltuples":`).Float64(reltuples).
			RawUnchecked(`,"relallvisible":0,"reltoastrelid":0,"relhasindex":`).Bool(relhasindex).
			RawUnchecked(`,"relisshared":false,"relpersistence":"p","relkind":`).String(relkind).
			RawUnchecked(`,"relnatts":`).Int(int64(relnatts)).
			RawUnchecked(`,"relchecks":`).Int(int64(relchecks)).
			RawUnchecked(`,"relhasrules":false,"relhastriggers":false,"relhassubclass":false,"relrowsecurity":false,"relforcerowsecurity":false,"relispopulated":`).Bool(relispopulated).
			RawUnchecked(`,"relreplident":"d","relispartition":false}`)
		buf = w.Bytes()
		return putCatalogRow(col, seq, buf)
	}

	for i := range snap.tables {
		t := &snap.tables[i]
		relkind := "r"
		populated := true
		if t.meta.isMaterializedView() {
			relkind = "m"
			populated = t.meta.MaterializedView.Populated
		}
		hasIdx := t.pkIdxOID != 0 || len(t.meta.Indexes) > 0
		if err := emit(t.oid, t.name, relkind, hasIdx, populated, len(t.cols), len(t.meta.Checks), float64(t.rowCount)); err != nil {
			return err
		}
		if t.pkIdxOID != 0 {
			pkLen := len(tablePrimaryKeyPointers(t.meta))
			if err := emit(t.pkIdxOID, t.name+"_pkey", "i", false, true, pkLen, 0, float64(t.rowCount)); err != nil {
				return err
			}
		}
		for j, idx := range t.meta.Indexes {
			if err := emit(t.idxOIDs[j], idx.Name, "i", false, true, len(idx.Paths), 0, float64(t.rowCount)); err != nil {
				return err
			}
		}
	}
	for i := range snap.views {
		v := &snap.views[i]
		if err := emit(v.oid, v.name, "v", false, true, len(v.meta.Outputs), 0, 0); err != nil {
			return err
		}
	}
	for i := range snap.sequences {
		s := &snap.sequences[i]
		if err := emit(s.oid, s.name, "S", false, true, 3, 0, 1); err != nil {
			return err
		}
	}
	for i := range snap.propertyGraphs {
		pg := &snap.propertyGraphs[i]
		if err := emit(pg.oid, pg.name, "g", false, true, 0, 0, 0); err != nil {
			return err
		}
	}
	return nil
}

func populatePGAttribute(col *store.Table, snap *pgCatalogSnapshot) error {
	var buf []byte
	seq := 0
	for i := range snap.tables {
		t := &snap.tables[i]
		for _, c := range t.cols {
			seq++
			attIdent := ""
			switch {
			case sota5EqFoldASCII(c.identity, "ALWAYS"):
				attIdent = "a"
			case sota5EqFoldASCII(c.identity, "BY DEFAULT") || sota5EqFoldASCII(c.identity, "BY_DEFAULT"):
				attIdent = "d"
			}
			attGen := ""
			if c.generatedExpr != "" {
				attGen = "s"
			}
			hasDef := c.defaultSQL != "" || c.generatedExpr != ""
			w := newPGJSONBuilder(buf[:0])
			w = w.RawUnchecked(`{"attrelid":`).Int(t.oid).
				RawUnchecked(`,"attname":`).String(c.name).
				RawUnchecked(`,"atttypid":`).Int(c.pgType.oid).
				RawUnchecked(`,"attlen":`).Int(c.pgType.typlen).
				RawUnchecked(`,"attnum":`).Int(c.attnum).
				RawUnchecked(`,"attndims":0,"atttypmod":`).Int(c.atttypmod()).
				RawUnchecked(`,"attbyval":`).Bool(c.pgType.typbyval).
				RawUnchecked(`,"attnotnull":`).Bool(c.notNull).
				RawUnchecked(`,"atthasdef":`).Bool(hasDef).
				RawUnchecked(`,"atthasmissing":false,"attidentity":`).String(attIdent).
				RawUnchecked(`,"attgenerated":`).String(attGen).
				RawUnchecked(`,"attisdropped":false,"attislocal":true,"attinhcount":0,"attcollation":0}`)
			buf = w.Bytes()
			if err := putCatalogRow(col, seq, buf); err != nil {
				return err
			}
		}
	}
	for i := range snap.views {
		v := &snap.views[i]
		textType := pgBuiltinTypes[6] // text
		for j, outName := range v.meta.Outputs {
			seq++
			w := newPGJSONBuilder(buf[:0])
			w = w.RawUnchecked(`{"attrelid":`).Int(v.oid).
				RawUnchecked(`,"attname":`).String(outName).
				RawUnchecked(`,"atttypid":`).Int(textType.oid).
				RawUnchecked(`,"attlen":`).Int(textType.typlen).
				RawUnchecked(`,"attnum":`).Int(int64(j + 1)).
				RawUnchecked(`,"attndims":0,"atttypmod":-1,"attbyval":`).Bool(textType.typbyval).
				RawUnchecked(`,"attnotnull":false,"atthasdef":false,"atthasmissing":false,"attidentity":"","attgenerated":"","attisdropped":false,"attislocal":true,"attinhcount":0,"attcollation":0}`)
			buf = w.Bytes()
			if err := putCatalogRow(col, seq, buf); err != nil {
				return err
			}
		}
	}
	return nil
}

func appendAttnumVector(dst []byte, colByPtr *bytemap.Table[int64], ptrs []string) []byte {
	for i, ptr := range ptrs {
		if i > 0 {
			dst = append(dst, ' ')
		}
		var attnum int64
		if colByPtr != nil {
			attnum, _ = colByPtr.GetString(ptr)
		}
		dst = strconv.AppendInt(dst, attnum, 10)
	}
	return dst
}

func populatePGIndex(col *store.Table, snap *pgCatalogSnapshot) error {
	var buf, vecBuf []byte
	seq := 0
	emit := func(idxOID, relOID int64, natts int, unique, primary bool, indkey []byte) error {
		seq++
		w := newPGJSONBuilder(buf[:0])
		w = w.RawUnchecked(`{"indexrelid":`).Int(idxOID).
			RawUnchecked(`,"indrelid":`).Int(relOID).
			RawUnchecked(`,"indnatts":`).Int(int64(natts)).
			RawUnchecked(`,"indnkeyatts":`).Int(int64(natts)).
			RawUnchecked(`,"indisunique":`).Bool(unique).
			RawUnchecked(`,"indnullsnotdistinct":false,"indisprimary":`).Bool(primary).
			RawUnchecked(`,"indisexclusion":false,"indimmediate":true,"indisclustered":false,"indisvalid":true,"indcheckxmin":false,"indisready":true,"indislive":true,"indisreplident":false,"indkey":`).String(byteview.String(indkey)).
			RawByteUnchecked('}')
		buf = w.Bytes()
		return putCatalogRow(col, seq, buf)
	}
	for i := range snap.tables {
		t := &snap.tables[i]
		if t.pkIdxOID != 0 {
			pkPtrs := tablePrimaryKeyPointers(t.meta)
			vecBuf = appendAttnumVector(vecBuf[:0], t.colByPtr, pkPtrs)
			if err := emit(t.pkIdxOID, t.oid, len(pkPtrs), true, true, vecBuf); err != nil {
				return err
			}
		}
		for j, idx := range t.meta.Indexes {
			vecBuf = appendAttnumVector(vecBuf[:0], t.colByPtr, idx.Paths)
			if err := emit(t.idxOIDs[j], t.oid, len(idx.Paths), idx.Unique, false, vecBuf); err != nil {
				return err
			}
		}
	}
	return nil
}

func pgFKActionCode(action string) string {
	trimmed := strings.TrimSpace(action)
	switch {
	case sota5EqFoldASCII(trimmed, "RESTRICT"):
		return "r"
	case sota5EqFoldASCII(trimmed, "CASCADE"):
		return "c"
	case sota5EqFoldASCII(trimmed, "SET NULL") || sota5EqFoldASCII(trimmed, "SET_NULL"):
		return "n"
	case sota5EqFoldASCII(trimmed, "SET DEFAULT") || sota5EqFoldASCII(trimmed, "SET_DEFAULT"):
		return "d"
	default:
		return "a" // NO ACTION
	}
}

func appendInt64ArrayJSON(w pgJSONBuilder, nums []int64) pgJSONBuilder {
	if nums == nil {
		return w.RawUnchecked("null")
	}
	w = w.RawByteUnchecked('[')
	for i, n := range nums {
		if i > 0 {
			w = w.RawByteUnchecked(',')
		}
		w = w.Int(n)
	}
	return w.RawByteUnchecked(']')
}

func attnumsForPointersInto(dst []int64, colByPtr *bytemap.Table[int64], ptrs []string) []int64 {
	if cap(dst) < len(ptrs) {
		dst = make([]int64, len(ptrs))
	} else {
		dst = dst[:len(ptrs)]
	}
	for i, ptr := range ptrs {
		var attnum int64
		if colByPtr != nil {
			attnum, _ = colByPtr.GetString(ptr)
		}
		dst[i] = attnum
	}
	return dst
}

func populatePGConstraint(col *store.Table, snap *pgCatalogSnapshot) error {
	var buf []byte
	var conkeyBuf, confkeyBuf []int64
	seq := 0
	emit := func(oid int64, conname, contype string, conrelid, conindid, confrelid int64, updType, delType, matchType string, conkey, confkey []int64) error {
		seq++
		w := newPGJSONBuilder(buf[:0])
		w = w.RawUnchecked(`{"oid":`).Int(oid).
			RawUnchecked(`,"conname":`).String(conname).
			RawUnchecked(`,"connamespace":`).Int(pgNamespacePublicOID).
			RawUnchecked(`,"contype":`).String(contype).
			RawUnchecked(`,"condeferrable":false,"condeferred":false,"convalidated":true,"conrelid":`).Int(conrelid).
			RawUnchecked(`,"contypid":0,"conindid":`).Int(conindid).
			RawUnchecked(`,"conparentid":0,"confrelid":`).Int(confrelid).
			RawUnchecked(`,"confupdtype":`).String(updType).
			RawUnchecked(`,"confdeltype":`).String(delType).
			RawUnchecked(`,"confmatchtype":`).String(matchType).
			RawUnchecked(`,"conislocal":true,"coninhcount":0,"connoinherit":true,"conkey":`)
		w = appendInt64ArrayJSON(w, conkey)
		w = w.RawUnchecked(`,"confkey":`)
		w = appendInt64ArrayJSON(w, confkey)
		w = w.RawByteUnchecked('}')
		buf = w.Bytes()
		return putCatalogRow(col, seq, buf)
	}

	for i := range snap.tables {
		t := &snap.tables[i]
		if t.pkIdxOID != 0 {
			pkPtrs := tablePrimaryKeyPointers(t.meta)
			conName := t.name + "_pkey"
			conOID := snap.oids.oidFor("con:" + t.name + ":" + conName)
			conkeyBuf = attnumsForPointersInto(conkeyBuf[:0], t.colByPtr, pkPtrs)
			if err := emit(conOID, conName, "p", t.oid, t.pkIdxOID, 0, " ", " ", " ", conkeyBuf, nil); err != nil {
				return err
			}
		}
		for j, idx := range t.meta.Indexes {
			if !idx.Unique {
				continue
			}
			conOID := snap.oids.oidFor("con:" + t.name + ":u:" + idx.Name)
			conkeyBuf = attnumsForPointersInto(conkeyBuf[:0], t.colByPtr, idx.Paths)
			if err := emit(conOID, idx.Name, "u", t.oid, t.idxOIDs[j], 0, " ", " ", " ", conkeyBuf, nil); err != nil {
				return err
			}
		}
		for _, fk := range t.meta.ForeignKeys {
			var refOID int64
			var confkey []int64
			if refTbl := snap.tableByName(fk.RefTable); refTbl != nil {
				refOID = refTbl.oid
				refPtrs := fk.RefColumns
				if len(refPtrs) == 0 {
					refPtrs = tablePrimaryKeyPointers(refTbl.meta)
				}
				confkeyBuf = attnumsForPointersInto(confkeyBuf[:0], refTbl.colByPtr, refPtrs)
				confkey = confkeyBuf
			}
			conOID := snap.oids.oidFor("con:" + t.name + ":f:" + fk.Name)
			conkeyBuf = attnumsForPointersInto(conkeyBuf[:0], t.colByPtr, fk.Columns)
			if err := emit(
				conOID, fk.Name, "f", t.oid, 0, refOID,
				pgFKActionCode(fk.OnUpdate), pgFKActionCode(fk.OnDelete), "s",
				conkeyBuf, confkey,
			); err != nil {
				return err
			}
		}
		for j := range t.meta.Checks {
			conName := ""
			if j < len(t.meta.CheckNames) {
				conName = t.meta.CheckNames[j]
			}
			if conName == "" {
				conName = fmt.Sprintf("%s_check_%d", t.name, j+1)
			}
			conOID := snap.oids.oidFor("con:" + t.name + ":c:" + conName)
			if err := emit(conOID, conName, "c", t.oid, 0, 0, " ", " ", " ", nil, nil); err != nil {
				return err
			}
		}
	}
	return nil
}

func populatePGAttrdef(col *store.Table, snap *pgCatalogSnapshot) error {
	var buf []byte
	seq := 0
	for i := range snap.tables {
		t := &snap.tables[i]
		for _, c := range t.cols {
			expr := c.defaultSQL
			if expr == "" {
				expr = c.generatedExpr
			}
			if expr == "" {
				continue
			}
			seq++
			oid := snap.oids.oidFor(fmt.Sprintf("attrdef:%s:%d", t.name, c.attnum))
			w := newPGJSONBuilder(buf[:0])
			w = w.RawUnchecked(`{"oid":`).Int(oid).
				RawUnchecked(`,"adrelid":`).Int(t.oid).
				RawUnchecked(`,"adnum":`).Int(c.attnum).
				RawUnchecked(`,"adbin":`).String(expr).
				RawByteUnchecked('}')
			buf = w.Bytes()
			if err := putCatalogRow(col, seq, buf); err != nil {
				return err
			}
		}
	}
	return nil
}

func populatePGSequences(col *store.Table, snap *pgCatalogSnapshot) error {
	var buf []byte
	for i, s := range snap.sequences {
		dataType := sota5ToLowerASCIIFast(s.meta.DataType)
		if dataType == "" {
			dataType = "bigint"
		}
		w := newPGJSONBuilder(buf[:0])
		w = w.RawUnchecked(`{"schemaname":"public","sequencename":`).String(s.name).
			RawUnchecked(`,"sequenceowner":`).String(sequenceOwnerName(s.owner)).RawUnchecked(`,"data_type":`).String(dataType).
			RawUnchecked(`,"start_value":`).Int(s.meta.Start).
			RawUnchecked(`,"min_value":`).Int(s.meta.MinValue).
			RawUnchecked(`,"max_value":`).Int(s.meta.MaxValue).
			RawUnchecked(`,"increment_by":`).Int(s.meta.Increment).
			RawUnchecked(`,"cycle":`).Bool(s.meta.Cycle).
			RawUnchecked(`,"cache_size":`).Int(s.meta.Cache).
			RawUnchecked(`,"last_value":`)
		if s.hasLast {
			w = w.Int(s.lastValue)
		} else {
			w = w.RawUnchecked("null")
		}
		w = w.RawByteUnchecked('}')
		buf = w.Bytes()
		if err := putCatalogRow(col, i+1, buf); err != nil {
			return err
		}
	}
	return nil
}

func populatePGMatviews(col *store.Table, snap *pgCatalogSnapshot) error {
	var buf []byte
	seq := 0
	for i := range snap.tables {
		t := &snap.tables[i]
		if !t.meta.isMaterializedView() {
			continue
		}
		seq++
		w := newPGJSONBuilder(buf[:0])
		w = w.RawUnchecked(`{"schemaname":"public","matviewname":`).String(t.name).
			RawUnchecked(`,"matviewowner":"vibedb","tablespace":null,"hasindexes":`).Bool(len(t.meta.Indexes) > 0).
			RawUnchecked(`,"ispopulated":`).Bool(t.meta.MaterializedView.Populated).
			RawUnchecked(`,"definition":`).String(t.meta.MaterializedView.Query).
			RawByteUnchecked('}')
		buf = w.Bytes()
		if err := putCatalogRow(col, seq, buf); err != nil {
			return err
		}
	}
	return nil
}

func populatePGTables(col *store.Table, snap *pgCatalogSnapshot) error {
	var buf []byte
	seq := 0
	for i := range snap.tables {
		t := &snap.tables[i]
		if t.meta.isMaterializedView() {
			continue
		}
		seq++
		hasIdx := t.pkIdxOID != 0 || len(t.meta.Indexes) > 0
		w := newPGJSONBuilder(buf[:0])
		w = w.RawUnchecked(`{"schemaname":"public","tablename":`).String(t.name).
			RawUnchecked(`,"tableowner":"vibedb","tablespace":null,"hasindexes":`).Bool(hasIdx).
			RawUnchecked(`,"hasrules":false,"hastriggers":false,"rowsecurity":false}`)
		buf = w.Bytes()
		if err := putCatalogRow(col, seq, buf); err != nil {
			return err
		}
	}
	return nil
}

func populatePGViews(col *store.Table, snap *pgCatalogSnapshot) error {
	var buf []byte
	for i, v := range snap.views {
		w := newPGJSONBuilder(buf[:0])
		w = w.RawUnchecked(`{"schemaname":"public","viewname":`).String(v.name).
			RawUnchecked(`,"viewowner":"vibedb","definition":`).String(v.meta.Query).
			RawByteUnchecked('}')
		buf = w.Bytes()
		if err := putCatalogRow(col, i+1, buf); err != nil {
			return err
		}
	}
	return nil
}

func populatePGIndexes(col *store.Table, snap *pgCatalogSnapshot) error {
	var buf []byte
	seq := 0
	for i := range snap.tables {
		t := &snap.tables[i]
		if t.pkIdxOID != 0 {
			pkPtrs := tablePrimaryKeyPointers(t.meta)
			cols := make([]string, len(pkPtrs))
			for k, ptr := range pkPtrs {
				cols[k] = columnNameFromPointer(ptr)
			}
			indexDef := fmt.Sprintf("CREATE UNIQUE INDEX %s_pkey ON public.%s (%s)", t.name, t.name, strings.Join(cols, ", "))
			seq++
			w := newPGJSONBuilder(buf[:0])
			w = w.RawUnchecked(`{"schemaname":"public","tablename":`).String(t.name).
				RawUnchecked(`,"indexname":`).String(t.name + "_pkey").
				RawUnchecked(`,"tablespace":null,"indexdef":`).String(indexDef).
				RawByteUnchecked('}')
			buf = w.Bytes()
			if err := putCatalogRow(col, seq, buf); err != nil {
				return err
			}
		}
		for _, idx := range t.meta.Indexes {
			cols := make([]string, len(idx.Paths))
			for k, ptr := range idx.Paths {
				cols[k] = columnNameFromPointer(ptr)
			}
			prefix := "CREATE INDEX"
			if idx.Unique {
				prefix = "CREATE UNIQUE INDEX"
			}
			method := ""
			if idx.Method != "" {
				method = " USING " + idx.Method
			}
			indexDef := fmt.Sprintf("%s %s ON public.%s%s (%s)", prefix, idx.Name, t.name, method, strings.Join(cols, ", "))
			seq++
			w := newPGJSONBuilder(buf[:0])
			w = w.RawUnchecked(`{"schemaname":"public","tablename":`).String(t.name).
				RawUnchecked(`,"indexname":`).String(idx.Name).
				RawUnchecked(`,"tablespace":null,"indexdef":`).String(indexDef).
				RawByteUnchecked('}')
			buf = w.Bytes()
			if err := putCatalogRow(col, seq, buf); err != nil {
				return err
			}
		}
	}
	seq, buf, err := populatePGHNSWIndexes(col, snap, seq, buf)
	if err != nil {
		return err
	}
	if _, _, err := populatePGSidecarIndexes(col, snap, seq, buf); err != nil {
		return err
	}
	return nil
}

func populatePGDescription(_ *store.Table) error {
	// VibeDB does not persist COMMENT ON metadata; an empty pg_description
	// relation allows ORM/psql/JDBC LEFT JOINs to resolve cleanly.
	return nil
}

func populatePGAM(col *store.Table) error {
	rows := []struct {
		oid     int64
		name    string
		handler string
		amtype  string
	}{
		{2, "heap", "heap_tableam_handler", "t"},
		{403, "btree", "bthandler", "i"},
		{405, "hash", "hashhandler", "i"},
		{783, "gist", "gisthandler", "i"},
		{2742, "gin", "ginhandler", "i"},
		{4096, "hnsw", "hnswhandler", "i"},
		{4097, "sparse", "sparsehandler", "i"},
	}
	var buf []byte
	for i, r := range rows {
		w := newPGJSONBuilder(buf[:0])
		w = w.RawUnchecked(`{"oid":`).Int(r.oid).
			RawUnchecked(`,"amname":`).String(r.name).
			RawUnchecked(`,"amhandler":`).String(r.handler).
			RawUnchecked(`,"amtype":`).String(r.amtype).
			RawByteUnchecked('}')
		buf = w.Bytes()
		if err := putCatalogRow(col, i+1, buf); err != nil {
			return err
		}
	}
	return nil
}

func populatePGEnum(_ *store.Table) error {
	// VibeDB does not define user ENUM types; expose an empty pg_enum relation
	// so Prisma/SQLAlchemy/GORM introspection queries execute without errors.
	return nil
}

func populatePGDatabase(col *store.Table, snap *pgCatalogSnapshot) error {
	dbName := snap.catalogName()
	oid := snap.oids.oidFor("db:" + dbName)
	w := newPGJSONBuilder(nil)
	w = w.RawUnchecked(`{"oid":`).Int(oid).
		RawUnchecked(`,"datname":`).String(dbName).
		RawUnchecked(`,"datdba":`).Int(pgSuperuserOID).
		RawUnchecked(`,"encoding":6,"datcollate":"en_US.UTF-8","datctype":"en_US.UTF-8","datistemplate":false,"datallowconn":true,"datconnlimit":-1,"datlastsysoid":16383,"datfrozenxid":1,"datminmxid":1,"dattablespace":1663,"datacl":null}`)
	return putCatalogRow(col, 1, w.Bytes())
}

func appendOptionalStringJSON(w pgJSONBuilder, s string, present bool) pgJSONBuilder {
	if !present {
		return w.RawUnchecked("null")
	}
	return w.String(s)
}
