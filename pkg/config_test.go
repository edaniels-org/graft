package graft

import (
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"go.viam.com/test"

	"github.com/edaniels/graft/errors"
)

func TestPersistReplacesConfigInOneStep(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "dotfiles.yml")
	link := filepath.Join(dir, "config.yml")
	before := []byte("connections: []\n")

	test.That(t, os.WriteFile(target, before, 0o600), test.ShouldBeNil)
	test.That(t, os.Chmod(target, 0o644), test.ShouldBeNil)
	test.That(t, os.Symlink("dotfiles.yml", link), test.ShouldBeNil)

	// A daemon that was killed while it saved leaves this.
	left := filepath.Join(dir, ".dotfiles.yml.1234")
	test.That(t, os.WriteFile(left, []byte("conn"), 0o600), test.ShouldBeNil)
	test.That(t, os.Chtimes(left, time.Time{}, time.Now().Add(-2*time.Hour)), test.ShouldBeNil)

	reader, err := os.Open(link)
	test.That(t, err, test.ShouldBeNil)

	defer reader.Close()

	conf := RootConfig{Connections: []ConnectionConfig{{Name: "c", Destination: "ssh://h"}}}
	test.That(t, conf.Persist(link), test.ShouldBeNil)

	// A program that has the file open still reads all of the old one.
	read, err := io.ReadAll(reader)
	test.That(t, err, test.ShouldBeNil)
	test.That(t, string(read), test.ShouldEqual, string(before))

	var saved RootConfig
	test.That(t, saved.Reload(target), test.ShouldBeNil)
	test.That(t, len(saved.Connections), test.ShouldEqual, 1)

	linkedTo, err := os.Readlink(link)
	test.That(t, err, test.ShouldBeNil)
	test.That(t, linkedTo, test.ShouldEqual, "dotfiles.yml")

	info, err := os.Stat(target)
	test.That(t, err, test.ShouldBeNil)
	test.That(t, info.Mode().Perm(), test.ShouldEqual, os.FileMode(0o600))

	entries, err := os.ReadDir(dir)
	test.That(t, err, test.ShouldBeNil)
	test.That(t, len(entries), test.ShouldEqual, 2)
}

func TestPersistWithoutAccess(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("root may write anything")
	}

	dir := t.TempDir()
	path := filepath.Join(dir, "config.yml")
	conf := RootConfig{Connections: []ConnectionConfig{{Name: "c", Destination: "ssh://h"}}}

	// A config that is read-only on purpose stays as it is.
	test.That(t, os.WriteFile(path, []byte("connections: []\n"), 0o400), test.ShouldBeNil)
	test.That(t, errors.Is(conf.Persist(path), os.ErrPermission), test.ShouldBeTrue)

	// One in a directory that takes no other file is still saved.
	test.That(t, os.Chmod(path, 0o600), test.ShouldBeNil)
	test.That(t, os.Chmod(dir, 0o500), test.ShouldBeNil)
	test.That(t, conf.Persist(path), test.ShouldBeNil)
	test.That(t, os.Chmod(dir, 0o700), test.ShouldBeNil)

	var saved RootConfig
	test.That(t, saved.Reload(path), test.ShouldBeNil)
	test.That(t, len(saved.Connections), test.ShouldEqual, 1)
}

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
