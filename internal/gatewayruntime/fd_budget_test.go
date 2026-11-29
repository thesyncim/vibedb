package gatewayruntime

import (
	"reflect"
	"testing"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/resourceguard"
)

func TestConfigListenerSocketDemand(t *testing.T) {
	for _, test := range []struct {
		name   string
		config Config
		want   []resourceguard.FDDemand
	}{
		{"defaults", Config{}, []resourceguard.FDDemand{{Name: "client connections", Count: 1024}}},
		{
			"every listener",
			Config{MaxConnections: 300, PGListenAddress: "127.0.0.1:5432", ReplicaControlManifestPath: "/etc/vibedb/rc"},
			[]resourceguard.FDDemand{
				{Name: "client connections", Count: 300},
				{Name: "PostgreSQL connections", Count: defaultPGMaxConnections},
				{Name: "gateway control connections", Count: gateway.AbsoluteMaxCatalogDrainConcurrency},
			},
		},
		{
			"explicit PostgreSQL cap",
			Config{PGListenAddress: "127.0.0.1:5432", PGMaxConnections: 64},
			[]resourceguard.FDDemand{{Name: "client connections", Count: 1024}, {Name: "PostgreSQL connections", Count: 64}},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := test.config.ListenerSocketDemand(); !reflect.DeepEqual(got, test.want) {
				t.Fatalf("demand = %+v, want %+v", got, test.want)
			}
		})
	}
}
