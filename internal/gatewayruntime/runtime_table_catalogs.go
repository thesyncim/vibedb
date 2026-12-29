package gatewayruntime

import (
	"fmt"

	"github.com/thesyncim/vibedb/internal/bytemap"
)

const (
	maxGatewayTableCatalogPathBytes = 64 << 10
	maxGatewayTableCatalogPaths     = 128
)

func loadGatewayTableCatalogPaths(path string) ([]string, error) {
	paths, exists, err := readCanonicalVibeJSONFile[[]string](path, maxGatewayTableCatalogPathBytes, true, false, false, ErrInvalidConfig)
	if err != nil || !exists || paths == nil || len(paths) > maxGatewayTableCatalogPaths {
		if err == nil {
			err = fmt.Errorf("%w: table catalog path list invalid or exceeds bounds", ErrInvalidConfig)
		}
		return nil, err
	}
	seen := bytemap.NewSet(len(paths))
	for _, entry := range paths {
		if err := validateGatewayConfigPath("table catalog fragment", entry, true); err != nil {
			return nil, err
		}
		if !seen.AddString(entry) {
			return nil, fmt.Errorf("%w: duplicate table catalog fragment", ErrInvalidConfig)
		}
	}
	return paths, nil
}
