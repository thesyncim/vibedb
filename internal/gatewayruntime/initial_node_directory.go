package gatewayruntime

import (
	"bytes"

	"github.com/thesyncim/vibedb/gateway"
)

func loadInitialNodeDirectory(path string) ([]gateway.NodeRecord, error) {
	if path == "" {
		return nil, nil
	}
	records, exists, err := readCanonicalVibeJSONFile[[]gateway.NodeRecord](path, 16<<20, false, false, false, gateway.ErrInvalidScalingMetadata)
	if err != nil {
		return nil, err
	}
	if !exists || len(records) == 0 || len(records) > gateway.MaxScalingNodes {
		return nil, gateway.ErrInvalidScalingMetadata
	}
	for index, record := range records {
		if !record.Valid() || record.Lifecycle != gateway.NodeActive || record.Revision != 1 || index > 0 && bytes.Compare(records[index-1].NodeID[:], record.NodeID[:]) >= 0 {
			return nil, gateway.ErrInvalidScalingMetadata
		}
	}
	return records, nil
}
