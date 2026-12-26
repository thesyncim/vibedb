package driver

import (
	"bytes"
	"errors"
	"fmt"
	"strings"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
	jsondoc "github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"
)

func tableMetaPrimaryKeys(meta *tableMeta) []string {
	if meta == nil {
		return nil
	}
	if len(meta.PrimaryKeys) > 1 {
		return meta.PrimaryKeys
	}
	if meta.PrimaryKey != "" {
		return []string{meta.PrimaryKey}
	}
	return nil
}

func cloneStringSlice(src []string) []string {
	if len(src) == 0 {
		return nil
	}
	dst := make([]string, len(src))
	for i := range src {
		dst[i] = strings.Clone(src[i])
	}
	return dst
}

func layoutIdentityToken(epoch *catalogLayoutEpoch) *catalogLayoutIdentity {
	if epoch == nil {
		return nil
	}
	return epoch.identity
}

func primaryPathsMatchStrings(paths [][]byte, want []string) bool {
	if len(paths) == 0 || len(paths) != len(want) {
		return false
	}
	for i := range want {
		if !bytes.Equal(paths[i], byteview.Bytes(want[i])) {
			return false
		}
	}
	return true
}

func primaryPathsMatchTable(paths [][]byte, primaryKey string, primaryKeys []string) bool {
	if len(primaryKeys) > 1 {
		return primaryPathsMatchStrings(paths, primaryKeys)
	}
	return len(paths) == 1 && bytes.Equal(paths[0], byteview.Bytes(primaryKey))
}

type schemaDDLTransform struct {
	truncate          bool
	seal              bool
	expirePartitions  bool
	expirePartPtr     vibejson.CompiledPointer
	expirePartType    string
	expireCutoffNum   int64
	expireCutoffStr   string
	expireCutoffIsNum bool
	renameOldKey      string
	renameNewKey      string
	dropKey           string
	addDefaultKey     string
	addDefaultVal     []byte
	typeConv          *AlterTypeConverter
	added             *addedColumn // local rewrites only
}

func prepareExpireTransform(transform *schemaDDLTransform, pm *tablePartitionMeta, expireBefore *sqlast.Operand) error {
	if pm == nil || pm.KeyColumn == "" {
		return errors.New("vibedb: EXPIRE PARTITIONS requires a partitioned table")
	}
	cutoffNum, cutoffStr, cutoffIsNum, err := parsePartitionCutoff(expireBefore, pm)
	if err != nil {
		return err
	}
	ptr, err := vibejson.CompilePointer(pm.KeyColumn)
	if err != nil {
		return err
	}
	transform.expirePartitions = true
	transform.expirePartPtr = ptr
	transform.expirePartType = pm.KeyType
	transform.expireCutoffNum = cutoffNum
	transform.expireCutoffStr = cutoffStr
	transform.expireCutoffIsNum = cutoffIsNum
	return nil
}

// shouldExpireDocument reports whether doc's partition key is strictly less
// than the configured EXPIRE PARTITIONS cutoff. Missing or NULL partition keys
// are preserved (matching SQL semantics and ExpireWideColumnarBefore).
func (t *schemaDDLTransform) shouldExpireDocument(doc []byte) (bool, error) {
	if t == nil || !t.expirePartitions {
		return false, nil
	}
	val, found, err := t.expirePartPtr.GetRaw(doc)
	if err != nil {
		return false, err
	}
	if !found || val.IsNull() {
		return false, nil
	}
	if t.expireCutoffIsNum {
		switch val.Kind() {
		case jsondoc.Number:
			if iv, ok := parseJSONInt64Fast(val.Bytes()); ok {
				return iv < t.expireCutoffNum, nil
			}
			return false, nil
		case jsondoc.String:
			if isTemporalPartitionType(t.expirePartType) {
				unq, ok, uerr := unquoteJSONStringBytes(val.Bytes(), nil)
				if uerr != nil || !ok {
					return false, uerr
				}
				if ns, _, tok := parseTimestampToNano(string(unq)); tok {
					return ns < t.expireCutoffNum, nil
				}
			}
			return false, nil
		default:
			return false, nil
		}
	}
	if val.Kind() == jsondoc.String {
		unq, ok, uerr := unquoteJSONStringBytes(val.Bytes(), nil)
		if uerr != nil || !ok {
			return false, uerr
		}
		return string(unq) < t.expireCutoffStr, nil
	}
	return false, nil
}

// copyDocument always returns owned bytes. The local replacement and shard
// copy paths can both release their source row as soon as this returns.
func (t *schemaDDLTransform) copyDocument(value []byte, maxBytes int) ([]byte, error) {
	switch {
	case t == nil:
	case t.renameOldKey != "" && t.renameNewKey != "":
		return rewriteJSONDocumentRenameColumn(value, t.renameOldKey, t.renameNewKey, maxBytes)
	case t.dropKey != "":
		return RewriteJSONDocumentDropColumn(value, t.dropKey, maxBytes)
	case t.addDefaultKey != "":
		return RewriteJSONDocumentAddDefaultColumn(value, t.addDefaultKey, t.addDefaultVal, maxBytes)
	case t.typeConv != nil:
		return t.typeConv.ConvertDocument(value, maxBytes)
	}
	return append([]byte(nil), value...), nil
}

func (t *schemaDDLTransform) close() {
	if t != nil && t.typeConv != nil {
		t.typeConv.Close()
		t.typeConv = nil
	}
}

// RewriteJSONDocumentDropColumn removes a top-level JSON object key dropKey
// from document while preserving exact scalar representations and member order.
// If dropKey is absent, a copy of document is returned unchanged.
func RewriteJSONDocumentDropColumn(document []byte, dropKey string, maxBytes int) ([]byte, error) {
	if dropKey == "" {
		return append([]byte(nil), document...), nil
	}
	parsed, err := vibejson.ParseOptions(document, vibejson.Options{ZeroCopy: true})
	if err != nil {
		return nil, fmt.Errorf("vibedb: DROP COLUMN requires an object document: %w", err)
	}
	root := parsed.Node()
	iter, ok := root.ObjectIter()
	if !ok {
		return nil, errors.New("vibedb: DROP COLUMN requires an object document")
	}
	var keyScratch [64]byte
	keyText := keyScratch[:0]
	found := false
	memberCount := 0
	for {
		key, _, ok := iter.NextRaw()
		if !ok {
			break
		}
		memberCount++
		var keyBytes []byte
		if raw, clean := key.StringBytes(); clean {
			keyBytes = raw
		} else {
			var textErr error
			keyText, _, textErr = key.AppendText(keyText[:0])
			if textErr != nil {
				return nil, fmt.Errorf("vibedb: decode document key: %w", textErr)
			}
			keyBytes = keyText
		}
		if string(keyBytes) == dropKey {
			found = true
		}
	}
	if !found {
		return append([]byte(nil), document...), nil
	}
	out := make([]byte, 0, len(document))
	out = append(out, '{')
	wrote := 0
	iter, _ = root.ObjectIter()
	for i := 0; i < memberCount; i++ {
		key, value, ok := iter.NextRaw()
		if !ok {
			break
		}
		var keyBytes []byte
		if raw, clean := key.StringBytes(); clean {
			keyBytes = raw
		} else {
			var textErr error
			keyText, _, textErr = key.AppendText(keyText[:0])
			if textErr != nil {
				return nil, fmt.Errorf("vibedb: decode document key: %w", textErr)
			}
			keyBytes = keyText
		}
		if string(keyBytes) == dropKey {
			continue
		}
		if wrote != 0 {
			out = append(out, ',')
		}
		out = append(out, key.Bytes()...)
		out = append(out, ':')
		out = append(out, value.Bytes()...)
		wrote++
		if maxBytes > 0 && len(out)+1 > maxBytes {
			return nil, durable.ErrDocumentTooLarge
		}
	}
	out = append(out, '}')
	if maxBytes > 0 && len(out) > maxBytes {
		return nil, durable.ErrDocumentTooLarge
	}
	return out, nil
}

// RewriteJSONDocumentAddDefaultColumn injects top-level key colKey with raw
// JSON value defaultJSON into document if colKey is absent. Existing members
// and exact scalar representations are preserved verbatim.
func RewriteJSONDocumentAddDefaultColumn(document []byte, colKey string, defaultJSON []byte, maxBytes int) ([]byte, error) {
	if colKey == "" || len(defaultJSON) == 0 {
		return append([]byte(nil), document...), nil
	}
	parsed, err := vibejson.ParseOptions(document, vibejson.Options{ZeroCopy: true})
	if err != nil {
		return nil, fmt.Errorf("vibedb: ADD COLUMN DEFAULT requires an object document: %w", err)
	}
	root := parsed.Node()
	iter, ok := root.ObjectIter()
	if !ok {
		return nil, errors.New("vibedb: ADD COLUMN DEFAULT requires an object document")
	}
	var keyScratch [64]byte
	keyText := keyScratch[:0]
	memberCount := 0
	for {
		key, _, ok := iter.NextRaw()
		if !ok {
			break
		}
		memberCount++
		var keyBytes []byte
		if raw, clean := key.StringBytes(); clean {
			keyBytes = raw
		} else {
			var textErr error
			keyText, _, textErr = key.AppendText(keyText[:0])
			if textErr != nil {
				return nil, fmt.Errorf("vibedb: decode document key: %w", textErr)
			}
			keyBytes = keyText
		}
		if string(keyBytes) == colKey {
			return append([]byte(nil), document...), nil
		}
	}
	encodedKey := appendJSONString(make([]byte, 0, len(colKey)+2), colKey)
	out := make([]byte, 0, len(document)+len(encodedKey)+len(defaultJSON)+2)
	out = append(out, '{')
	wrote := 0
	iter, _ = root.ObjectIter()
	for i := 0; i < memberCount; i++ {
		key, value, ok := iter.NextRaw()
		if !ok {
			break
		}
		if wrote != 0 {
			out = append(out, ',')
		}
		out = append(out, key.Bytes()...)
		out = append(out, ':')
		out = append(out, value.Bytes()...)
		wrote++
		if maxBytes > 0 && len(out)+1 > maxBytes {
			return nil, durable.ErrDocumentTooLarge
		}
	}
	if wrote != 0 {
		out = append(out, ',')
	}
	out = append(out, encodedKey...)
	out = append(out, ':')
	out = append(out, defaultJSON...)
	out = append(out, '}')
	if maxBytes > 0 && len(out) > maxBytes {
		return nil, durable.ErrDocumentTooLarge
	}
	return out, nil
}

// rewriteJSONDocumentRenameColumn renames a top-level JSON object key from
// oldKey to newKey while preserving exact scalar representations and member
// order. If oldKey is absent, a copy of document is returned unchanged.
func rewriteJSONDocumentRenameColumn(document []byte, oldKey, newKey string, maxBytes int) ([]byte, error) {
	if oldKey == "" || newKey == "" || oldKey == newKey {
		return append([]byte(nil), document...), nil
	}
	parsed, err := vibejson.ParseOptions(document, vibejson.Options{ZeroCopy: true})
	if err != nil {
		return nil, fmt.Errorf("vibedb: RENAME COLUMN requires an object document: %w", err)
	}
	root := parsed.Node()
	iter, ok := root.ObjectIter()
	if !ok {
		return nil, errors.New("vibedb: RENAME COLUMN requires an object document")
	}
	var keyScratch [64]byte
	keyText := keyScratch[:0]
	oldFound := false
	memberCount := 0
	for {
		key, _, ok := iter.NextRaw()
		if !ok {
			break
		}
		memberCount++
		var keyBytes []byte
		if raw, clean := key.StringBytes(); clean {
			keyBytes = raw
		} else {
			var textErr error
			keyText, _, textErr = key.AppendText(keyText[:0])
			if textErr != nil {
				return nil, fmt.Errorf("vibedb: decode document key: %w", textErr)
			}
			keyBytes = keyText
		}
		if string(keyBytes) == oldKey {
			oldFound = true
		}
	}
	if !oldFound {
		return append([]byte(nil), document...), nil
	}
	encodedNewKey := appendJSONString(make([]byte, 0, len(newKey)+2), newKey)
	out := make([]byte, 0, len(document)+len(encodedNewKey))
	out = append(out, '{')
	wrote := 0
	iter, _ = root.ObjectIter()
	for i := 0; i < memberCount; i++ {
		key, value, ok := iter.NextRaw()
		if !ok {
			break
		}
		var keyBytes []byte
		if raw, clean := key.StringBytes(); clean {
			keyBytes = raw
		} else {
			var textErr error
			keyText, _, textErr = key.AppendText(keyText[:0])
			if textErr != nil {
				return nil, fmt.Errorf("vibedb: decode document key: %w", textErr)
			}
			keyBytes = keyText
		}
		k := string(keyBytes)
		// Drop any stale pre-existing newKey member when oldKey is being moved to newKey.
		if k == newKey {
			continue
		}
		if wrote != 0 {
			out = append(out, ',')
		}
		if k == oldKey {
			out = append(out, encodedNewKey...)
		} else {
			out = append(out, key.Bytes()...)
		}
		out = append(out, ':')
		out = append(out, value.Bytes()...)
		wrote++
		if maxBytes > 0 && len(out)+1 > maxBytes {
			return nil, durable.ErrDocumentTooLarge
		}
	}
	out = append(out, '}')
	if maxBytes > 0 && len(out) > maxBytes {
		return nil, durable.ErrDocumentTooLarge
	}
	return out, nil
}

func validateAlterTypeUsingExpr(text string, pos int, expr *sqlast.ScalarExpr, usingSQL string) error {
	trimmed := strings.TrimSpace(usingSQL)
	if trimmed == "" {
		return sqlast.NewFeatureNotSupportedError(text, pos, "empty USING expression in ALTER COLUMN TYPE is not supported")
	}
	if local := sqlast.LocalValue(trimmed); local != "" {
		return alterTypeLocalValueError(text, pos, local)
	}
	if expr != nil {
		if err := validateAlterTypeUsingAST(text, pos, expr); err != nil {
			return err
		}
	}
	stmt, err := query.PrepareStatement("SELECT (" + trimmed + ") FROM _alter_type")
	if err != nil {
		return err
	}
	stmt.Release()
	return nil
}

func alterTypeLocalValueError(text string, pos int, what string) error {
	return sqlast.NewFeatureNotSupportedError(text, pos,
		"ALTER COLUMN TYPE ... USING with "+what+" is not supported on the cluster endpoint: each replica converts the rows itself, and the value differs between them. "+
			"Add a column of the new type, UPDATE it, then drop the old column")
}

func validateAlterTypeUsingAST(text string, pos int, expr *sqlast.ScalarExpr) error {
	if expr == nil {
		return nil
	}
	switch expr.Kind {
	case sqlast.ScalarAggregate:
		return sqlast.NewFeatureNotSupportedError(text, pos, "aggregate functions are not allowed in ALTER COLUMN TYPE USING")
	case sqlast.ScalarScore:
		return sqlast.NewFeatureNotSupportedError(text, pos, "SCORE() is not allowed in ALTER COLUMN TYPE USING")
	}
	if err := validateAlterTypeUsingAST(text, pos, expr.Left); err != nil {
		return err
	}
	if err := validateAlterTypeUsingAST(text, pos, expr.Right); err != nil {
		return err
	}
	if err := validateAlterTypeUsingAST(text, pos, expr.Else); err != nil {
		return err
	}
	for i := range expr.Whens {
		w := &expr.Whens[i]
		if err := validateAlterTypeUsingPredAST(text, pos, w.Predicate); err != nil {
			return err
		}
		if err := validateAlterTypeUsingAST(text, pos, w.Match); err != nil {
			return err
		}
		if err := validateAlterTypeUsingAST(text, pos, w.Result); err != nil {
			return err
		}
	}
	return nil
}

func validateAlterTypeUsingPredAST(text string, pos int, expr *sqlast.Expr) error {
	if expr == nil {
		return nil
	}
	if expr.Subquery != nil {
		return sqlast.NewFeatureNotSupportedError(text, pos, "subqueries are not allowed in ALTER COLUMN TYPE USING")
	}
	if err := validateAlterTypeUsingAST(text, pos, expr.ScalarLeft); err != nil {
		return err
	}
	if err := validateAlterTypeUsingAST(text, pos, expr.ScalarRight); err != nil {
		return err
	}
	for i := range expr.Kids {
		if err := validateAlterTypeUsingPredAST(text, pos, expr.Kids[i]); err != nil {
			return err
		}
	}
	return nil
}

func isSQLIdentStart(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_'
}

func isSQLIdentPart(c byte) bool {
	return isSQLIdentStart(c) || (c >= '0' && c <= '9')
}
