package ext

import (
	"strings"
	"sync"
)

// imageManagers caches the Manager for each canonical Snapshot image. Images
// come from cluster catalog generations, so the distinct images a process
// sees are the extension sets the cluster has enabled; each is built once.
var imageManagers sync.Map // string -> *Manager

// ManagerForImage returns the shared, immutable Manager restored from a
// canonical Snapshot image. The empty image is no extensions (nil Manager).
// A warm lookup does not allocate. Callers must not mutate the result.
func ManagerForImage(image string) (*Manager, error) {
	if image == "" {
		return nil, nil
	}
	if cached, ok := imageManagers.Load(image); ok {
		return cached.(*Manager), nil
	}
	m := NewManager()
	if err := m.Restore([]byte(image)); err != nil {
		return nil, err
	}
	actual, _ := imageManagers.LoadOrStore(strings.Clone(image), m)
	return actual.(*Manager), nil
}
