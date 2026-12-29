package driver

import (
	"bytes"
	"errors"
	"fmt"
	"strings"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
	jsondoc "github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"
)

func (meta *tableMeta) primaryKeyPaths() []string {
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

func (epoch *catalogLayoutEpoch) identityToken() *catalogLayoutIdentity {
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

func (transform *schemaDDLTransform) prepareExpireTransform(pm *tablePartitionMeta, expireBefore *sqlast.Operand) error {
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

func decodeObjectKeyBytes(key vibejson.RawValue, scratch *[]byte) ([]byte, error) {
	if raw, clean := key.StringBytes(); clean {
		return raw, nil
	}
	var err error
	*scratch, _, err = key.AppendText((*scratch)[:0])
	if err != nil {
		return nil, fmt.Errorf("vibedb: decode document key: %w", err)
	}
	return *scratch, nil
}

// rewriteTopLevelJSONObject parses document as a JSON object and emits a new
// object by invoking emit(out, keyBytes, keyRaw, valRaw) for each member.
// Calling emit with nil keyBytes allows appending extra members at the end.
func rewriteTopLevelJSONObject(
	root vibejson.Node,
	capHint int,
	maxBytes int,
	keyScratch *[]byte,
	emit func(out []byte, keyBytes []byte, keyRaw, valRaw vibejson.RawValue, wrote *int) ([]byte, error),
	tail func(out []byte, wrote *int) []byte,
) ([]byte, error) {
	out := make([]byte, 0, capHint)
	out = append(out, '{')
	wrote := 0
	iter, _ := root.ObjectIter()
	for {
		key, value, ok := iter.NextRaw()
		if !ok {
			break
		}
		keyBytes, err := decodeObjectKeyBytes(key, keyScratch)
		if err != nil {
			return nil, err
		}
		out, err = emit(out, keyBytes, key, value, &wrote)
		if err != nil {
			return nil, err
		}
		if maxBytes > 0 && len(out)+1 > maxBytes {
			return nil, durable.ErrDocumentTooLarge
		}
	}
	if tail != nil {
		out = tail(out, &wrote)
	}
	out = append(out, '}')
	if maxBytes > 0 && len(out) > maxBytes {
		return nil, durable.ErrDocumentTooLarge
	}
	return out, nil
}

func appendJSONMember(out, rawKey, rawVal []byte, wrote *int) []byte {
	if *wrote != 0 {
		out = append(out, ',')
	}
	out = append(out, rawKey...)
	out = append(out, ':')
	out = append(out, rawVal...)
	*wrote++
	return out
}

func parseObjectForRewrite(document []byte, opLabel string) (vibejson.Node, bool, error) {
	parsed, err := vibejson.ParseOptions(document, vibejson.Options{ZeroCopy: true})
	if err != nil {
		return vibejson.Node{}, false, fmt.Errorf("vibedb: %s requires an object document: %w", opLabel, err)
	}
	root := parsed.Node()
	if _, ok := root.ObjectIter(); !ok {
		return vibejson.Node{}, false, fmt.Errorf("vibedb: %s requires an object document", opLabel)
	}
	return root, true, nil
}

func objectHasTopLevelKey(root vibejson.Node, target string, keyScratch *[]byte) (bool, []byte, error) {
	iter, _ := root.ObjectIter()
	for {
		key, val, ok := iter.NextRaw()
		if !ok {
			return false, nil, nil
		}
		keyBytes, err := decodeObjectKeyBytes(key, keyScratch)
		if err != nil {
			return false, nil, err
		}
		if string(keyBytes) == target {
			return true, val.Bytes(), nil
		}
	}
}

// RewriteJSONDocumentDropColumn removes a top-level JSON object key dropKey
// from document while preserving exact scalar representations and member order.
// If dropKey is absent, a copy of document is returned unchanged.
func RewriteJSONDocumentDropColumn(document []byte, dropKey string, maxBytes int) ([]byte, error) {
	if dropKey == "" {
		return append([]byte(nil), document...), nil
	}
	root, _, err := parseObjectForRewrite(document, "DROP COLUMN")
	if err != nil {
		return nil, err
	}
	var keyScratch [64]byte
	keyText := keyScratch[:0]
	found, _, err := objectHasTopLevelKey(root, dropKey, &keyText)
	if err != nil || !found {
		return append([]byte(nil), document...), err
	}
	return rewriteTopLevelJSONObject(root, len(document), maxBytes, &keyText,
		func(out, keyBytes []byte, key, value vibejson.RawValue, wrote *int) ([]byte, error) {
			if string(keyBytes) == dropKey {
				return out, nil
			}
			return appendJSONMember(out, key.Bytes(), value.Bytes(), wrote), nil
		}, nil)
}

// RewriteJSONDocumentAddDefaultColumn injects top-level key colKey with raw
// JSON value defaultJSON into document if colKey is absent. Existing members
// and exact scalar representations are preserved verbatim.
func RewriteJSONDocumentAddDefaultColumn(document []byte, colKey string, defaultJSON []byte, maxBytes int) ([]byte, error) {
	if colKey == "" || len(defaultJSON) == 0 {
		return append([]byte(nil), document...), nil
	}
	root, _, err := parseObjectForRewrite(document, "ADD COLUMN DEFAULT")
	if err != nil {
		return nil, err
	}
	var keyScratch [64]byte
	keyText := keyScratch[:0]
	found, _, err := objectHasTopLevelKey(root, colKey, &keyText)
	if err != nil || found {
		return append([]byte(nil), document...), err
	}
	encodedKey := appendJSONString(make([]byte, 0, len(colKey)+2), colKey)
	return rewriteTopLevelJSONObject(root, len(document)+len(encodedKey)+len(defaultJSON)+2, maxBytes, &keyText,
		func(out, _ []byte, key, value vibejson.RawValue, wrote *int) ([]byte, error) {
			return appendJSONMember(out, key.Bytes(), value.Bytes(), wrote), nil
		},
		func(out []byte, wrote *int) []byte {
			return appendJSONMember(out, encodedKey, defaultJSON, wrote)
		})
}

// rewriteJSONDocumentRenameColumn renames a top-level JSON object key from
// oldKey to newKey while preserving exact scalar representations and member
// order. If oldKey is absent, a copy of document is returned unchanged.
func rewriteJSONDocumentRenameColumn(document []byte, oldKey, newKey string, maxBytes int) ([]byte, error) {
	if oldKey == "" || newKey == "" || oldKey == newKey {
		return append([]byte(nil), document...), nil
	}
	root, _, err := parseObjectForRewrite(document, "RENAME COLUMN")
	if err != nil {
		return nil, err
	}
	var keyScratch [64]byte
	keyText := keyScratch[:0]
	oldFound, _, err := objectHasTopLevelKey(root, oldKey, &keyText)
	if err != nil || !oldFound {
		return append([]byte(nil), document...), err
	}
	encodedNewKey := appendJSONString(make([]byte, 0, len(newKey)+2), newKey)
	return rewriteTopLevelJSONObject(root, len(document)+len(encodedNewKey), maxBytes, &keyText,
		func(out, keyBytes []byte, key, value vibejson.RawValue, wrote *int) ([]byte, error) {
			k := string(keyBytes)
			// Drop any stale pre-existing newKey member when oldKey is being moved to newKey.
			if k == newKey {
				return out, nil
			}
			rawKey := key.Bytes()
			if k == oldKey {
				rawKey = encodedNewKey
			}
			return appendJSONMember(out, rawKey, value.Bytes(), wrote), nil
		}, nil)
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
