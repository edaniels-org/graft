package graft

import (
	"testing"

	"go.viam.com/test"

	"github.com/edaniels/graft/errors"
)

func TestRootConfigSyncConfigFor(t *testing.T) {
	conf := &RootConfig{
		Connections: []ConnectionConfig{{
			Name:        "conn",
			Destination: "ssh://u@h",
			Synchronizations: []SynchronizationIntentConfig{
				{FromLocal: "/plain", ToRemote: "/P"},
				{FromLocal: "/tight", ToRemote: "/T", DefaultFileMode: "600", DefaultDirectoryMode: "700"},
			},
		}},
	}

	t.Run("returns recorded modes for a known sync", func(t *testing.T) {
		found := conf.SyncConfigFor("conn", "/tight")
		test.That(t, found.DefaultFileMode, test.ShouldEqual, "600")
		test.That(t, found.DefaultDirectoryMode, test.ShouldEqual, "700")
	})

	t.Run("returns empty modes for a sync without them", func(t *testing.T) {
		found := conf.SyncConfigFor("conn", "/plain")
		test.That(t, found.DefaultFileMode, test.ShouldBeEmpty)
		test.That(t, found.DefaultDirectoryMode, test.ShouldBeEmpty)
	})

	t.Run("returns empty modes for unknown connection or sync", func(t *testing.T) {
		found := conf.SyncConfigFor("other", "/tight")
		test.That(t, found.DefaultFileMode, test.ShouldBeEmpty)
		test.That(t, found.DefaultDirectoryMode, test.ShouldBeEmpty)

		found = conf.SyncConfigFor("conn", "/unknown")
		test.That(t, found.DefaultFileMode, test.ShouldBeEmpty)
		test.That(t, found.DefaultDirectoryMode, test.ShouldBeEmpty)
	})

	t.Run("relative config entry matches a canonical query", func(t *testing.T) {
		// Entries persisted with a relative fromLocal (e.g. a legacy "."
		// entry) must still match the canonical path the Sync RPC queries
		// with, or a bare graft sync after restart drops the entry's modes
		// and includes.
		relConf := &RootConfig{
			Connections: []ConnectionConfig{{
				Name:        "conn",
				Destination: "ssh://u@h",
				LocalRoot:   "/root",
				Synchronizations: []SynchronizationIntentConfig{
					{FromLocal: ".", ToRemote: "/R", DefaultFileMode: "640", DefaultDirectoryMode: "750", SyncInclude: []string{"x"}},
				},
			}},
		}

		found := relConf.SyncConfigFor("conn", "/root")
		test.That(t, found.DefaultFileMode, test.ShouldEqual, "640")
		test.That(t, found.DefaultDirectoryMode, test.ShouldEqual, "750")
		test.That(t, found.SyncInclude, test.ShouldResemble, []string{"x"})
	})
}

func TestConnectionConfigValidateSyncModes(t *testing.T) {
	base := ConnectionConfig{Name: "conn", Destination: "ssh://u@h"}

	t.Run("empty modes are valid", func(t *testing.T) {
		conf := base
		conf.Synchronizations = []SynchronizationIntentConfig{
			{FromLocal: "/a", ToRemote: "/A"},
		}

		test.That(t, conf.Validate(), test.ShouldBeNil)
	})

	t.Run("valid explicit modes pass", func(t *testing.T) {
		conf := base
		conf.Synchronizations = []SynchronizationIntentConfig{
			{FromLocal: "/a", ToRemote: "/A", DefaultFileMode: "640", DefaultDirectoryMode: "750"},
		}

		test.That(t, conf.Validate(), test.ShouldBeNil)
	})

	t.Run("unparseable file mode fails", func(t *testing.T) {
		conf := base
		conf.Synchronizations = []SynchronizationIntentConfig{
			{FromLocal: "/a", ToRemote: "/A", DefaultFileMode: "banana"},
		}

		test.That(t, conf.Validate(), test.ShouldNotBeNil)
	})

	t.Run("file mode with exec bits fails", func(t *testing.T) {
		conf := base
		conf.Synchronizations = []SynchronizationIntentConfig{
			{FromLocal: "/a", ToRemote: "/A", DefaultFileMode: "755"},
		}

		test.That(t, conf.Validate(), test.ShouldNotBeNil)
	})

	t.Run("directory mode with non-permission bits fails", func(t *testing.T) {
		conf := base
		conf.Synchronizations = []SynchronizationIntentConfig{
			{FromLocal: "/a", ToRemote: "/A", DefaultDirectoryMode: "1777"},
		}

		test.That(t, conf.Validate(), test.ShouldNotBeNil)
	})
}

func TestConnectionConfigValidateEnvForward(t *testing.T) {
	base := ConnectionConfig{Name: "conn", Destination: "ssh://u@h"}

	t.Run("unique names are valid", func(t *testing.T) {
		conf := base
		conf.EnvForward = []string{"FOO_API_KEY", "FOO_APP_KEY"}

		test.That(t, conf.Validate(), test.ShouldBeNil)
	})

	t.Run("duplicate name fails", func(t *testing.T) {
		conf := base
		conf.EnvForward = []string{"FOO_API_KEY", "FOO_API_KEY"}

		err := conf.Validate()
		test.That(t, err, test.ShouldNotBeNil)
		test.That(t, errors.Is(err, errConnectionConfigDuplicateForwarding), test.ShouldBeTrue)
	})
}
