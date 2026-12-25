package graft

import (
	"os"
	"strings"
	"testing"

	"go.viam.com/test"

	graftv1 "github.com/edaniels/graft/gen/proto/graft/v1"
)

func TestRequestsFailIfConfigCanNotBeSaved(t *testing.T) {
	srv, configPath := newTestLocalServer(t, &RootConfig{})
	srv.connMgr.RegisterConnectorFactory(sshSchemeName, &aliasConnectorFactory{})
	test.That(t, connectSSH(t.Context(), srv, "dev", "host"), test.ShouldBeNil)
	test.That(t, connectSSH(t.Context(), srv, "gone", "host"), test.ShouldBeNil)

	// Nobody can write a file where a directory is, not even root.
	test.That(t, os.Remove(configPath), test.ShouldBeNil)
	test.That(t, os.Mkdir(configPath, 0o700), test.ShouldBeNil)

	_, rootsErr := srv.UpdateConnectionRoots(t.Context(), &graftv1.UpdateConnectionRootsRequest{ConnectionName: "dev", RemoteRoot: "/srv"})

	for what, err := range map[string]error{
		"forward a variable":  srv.UpdateEnvForward([]string{"KEY"}, "dev"),
		"forward a command":   srv.UpdateForwardCommands([]ForwardCommandIntent{{Name: "make"}}, "dev"),
		"forward the agent":   srv.SetForwardAgent(true, "dev"),
		"set the remote root": rootsErr,
		"disconnect":          disconnect(t.Context(), srv, "gone"),
	} {
		t.Run(what, func(t *testing.T) {
			test.That(t, err, test.ShouldNotBeNil)
			test.That(t, err.Error(), test.ShouldContainSubstring, "config can not be saved")
		})
	}

	// The client goes on after connecting and says that at the end.
	test.That(t, connectSSH(t.Context(), srv, "new", "host"), test.ShouldBeNil)

	client, _ := newTestLocalClient(t, srv)
	client.handleErrorMiddleware = func(err error) error { return err }

	err := client.postInitConnection(t.Context(), "new", ConnectParams{ForwardCommands: []string{"go"}, PortForwards: []string{"1:2:3"}})
	test.That(t, err, test.ShouldNotBeNil)
	test.That(t, strings.Count(err.Error(), configUnsavedMessage), test.ShouldEqual, 1)
	test.That(t, err.Error(), test.ShouldContainSubstring, "1:2:3")
	test.That(t, srv.connMgr.Connections()["new"].ForwardIntents(), test.ShouldHaveLength, 1)

	// The next request that can save the config saves all of it.
	test.That(t, os.Remove(configPath), test.ShouldBeNil)
	test.That(t, srv.UpdateEnvForward([]string{"OTHER"}, "dev"), test.ShouldBeNil)

	var saved RootConfig
	test.That(t, saved.Reload(configPath), test.ShouldBeNil)
	test.That(t, len(saved.Connections), test.ShouldEqual, 2)
	test.That(t, saved.Connections[0].EnvForward, test.ShouldResemble, []string{"KEY", "OTHER"})
	test.That(t, saved.Connections[0].Forward, test.ShouldResemble, []string{"make"})
	test.That(t, saved.Connections[1].Name, test.ShouldEqual, "new")

	// A read-only config that has everything is fine.
	test.That(t, os.Chmod(configPath, 0o400), test.ShouldBeNil)
	test.That(t, connectSSH(t.Context(), srv, "new", "host"), test.ShouldBeNil)
	test.That(t, client.postInitConnection(t.Context(), "new", ConnectParams{ForwardCommands: []string{"go"}}), test.ShouldBeNil)
}
