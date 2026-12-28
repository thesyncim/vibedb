package driver

import (
	"fmt"
	"path/filepath"
	"unicode/utf8"
)

// CatalogTableFiles reads the SQL catalog at path, without opening the
// database or taking its lock, and returns each table's primary store file
// under path+".tables". Offline tools such as vibedb-verify use it to check
// every table the catalog names. found is false when no catalog exists at
// path.
func CatalogTableFiles(path string) (files map[string]string, found bool, err error) {
	raw, found, err := readCatalogFile(path)
	if err != nil || !found {
		return nil, found, err
	}
	if !utf8.Valid(raw) {
		return nil, true, fmt.Errorf("vibedb: read SQL catalog %s: catalog text is not valid UTF-8", path)
	}
	var catalog catalogFile
	if err := decodeCatalogJSON(raw, (*catalogFileVibe)(&catalog)); err != nil {
		return nil, true, fmt.Errorf("vibedb: read SQL catalog %s: %w", path, err)
	}
	if catalog.Version != catalogVersion || catalog.Tables == nil {
		return nil, true, fmt.Errorf("vibedb: unsupported SQL catalog version %d", catalog.Version)
	}
	dir := path + ".tables"
	files = make(map[string]string, catalog.Tables.len())
	for name, meta := range catalog.Tables.all {
		if meta == nil || meta.Storage == "" {
			return nil, true, fmt.Errorf("vibedb: SQL catalog %s: table %q has no storage identity", path, name)
		}
		if err := validateStorageIdentity(meta.Storage); err != nil {
			return nil, true, fmt.Errorf("vibedb: SQL catalog %s: table %q: %w", path, name, err)
		}
		files[name] = filepath.Join(dir, meta.Storage+".vjc")
	}
	return files, true, nil
}
