//go:build norepl

package driver

import "fmt"

// migrateCatalogFormatOnOpen validates c.FormatVersion for standalone norepl
// builds without linking internal/clusterversion or internal/buildgate.
func migrateCatalogFormatOnOpen(c *catalogFile) (int, error) {
	if c == nil {
		return 0, fmt.Errorf("vibedb: nil catalog")
	}
	steps := 0
	switch c.FormatVersion {
	case "", "1.0":
		steps = 1
	case "1.1":
	default:
		return 0, fmt.Errorf("invalid catalog format_version %q", c.FormatVersion)
	}
	if steps > 0 {
		c.ensureObjectMaps()
		if c.ReplicatedShardStore == nil && c.ShardStore == nil {
			c.FormatVersion = "1.1"
		}
	}
	return steps, nil
}
