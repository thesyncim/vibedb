package pgwire

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/settings"
)

// Every parameter this layer accepts is defined in the registry, so its type,
// context and description come from one place.
func TestEveryParameterIsRegistered(t *testing.T) {
	for _, e := range parameters {
		name, p := e.canonical, e.p
		if p.setting == nil {
			t.Errorf("parameter %q has no registry definition", name)
			continue
		}
		if p.setting.Name != name {
			t.Errorf("parameter %q is registered as %q", name, p.setting.Name)
		}
	}
	for _, def := range settings.All() {
		if _, ok := parameterByName(def.Name); !ok {
			t.Errorf("registry setting %q is not served", def.Name)
		}
	}
}

func TestRegistryVersionMatchesServer(t *testing.T) {
	for name, want := range map[string]string{"server_version": serverVersion, "server_version_num": serverVersionNum} {
		def, _ := settings.Lookup(name)
		if def.Default != want {
			t.Errorf("%s registry default %q, server reports %q", name, def.Default, want)
		}
	}
}
