package graft

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"unicode"

	"github.com/edaniels/graft/errors"
)

// ServiceManager manages a system-level service for the graft daemon.
type ServiceManager interface {
	Install(binaryPath string) error
	Uninstall() error
	Status() (ServiceStatus, error)
	Start() error
	Stop() error
}

// ServiceStatus describes the current state of the daemon service.
type ServiceStatus struct {
	Installed  bool
	Loaded     bool
	Running    bool
	Starting   bool // also while systemd waits to start it again
	PID        int
	BinaryPath string
	Label      string
}

// runServiceCommand runs the given command and returns its output. If it fails, the error also says what the command said.
func runServiceCommand(name string, args ...string) ([]byte, error) {
	output, err := exec.CommandContext(context.Background(), name, args...).CombinedOutput()
	if reason := strings.TrimSpace(string(output)); err != nil && reason != "" {
		err = errors.WrapSuffix(err, reason)
	}

	return output, errors.Wrap(err)
}

// serviceVariables are the variables that the daemon and the programs it runs need from the shell of the user, besides PATH.
// The login service has none of them otherwise.
var serviceVariables = []string{
	"GRAFT_CONFIG_HOME", "GRAFT_STATE_HOME", "GRAFT_CACHE_HOME", "GRAFT_UPDATE_URL",
	"XDG_CONFIG_HOME", "XDG_STATE_HOME", "XDG_CACHE_HOME",
	"DOCKER_HOST", "DOCKER_CONTEXT", "DOCKER_CONFIG", "DOCKER_CERT_PATH", "DOCKER_TLS_VERIFY",
}

// A serviceVariable is an environment variable of the login service.
type serviceVariable struct {
	Name, Value string
}

// serviceEnvironment returns the environment of the login service, which is that of the shell that installs it. PATH also has
// the directories in defaultPath.
func serviceEnvironment(homeDir, defaultPath string) []serviceVariable {
	sessions := filepath.Join(graftStateHome(homeDir), "local", "sessions")

	var dirs []string

	for _, dir := range filepath.SplitList(os.Getenv("PATH") + ":" + defaultPath + ":" + filepath.Join(homeDir, ".local", "bin")) {
		// The shims are those of the shell and go away with it.
		if _, isShims := hasPathPrefix(dir, sessions); filepath.IsAbs(dir) && !isShims && !hasControl(dir) {
			dirs = append(dirs, dir)
		}
	}

	variables := []serviceVariable{{"PATH", dedupePATH(strings.Join(dirs, ":"))}}

	for _, name := range serviceVariables {
		if value := os.Getenv(name); value != "" && !hasControl(value) {
			variables = append(variables, serviceVariable{name, value})
		}
	}

	return variables
}

// hasControl returns whether text has a character such as a line break, which would end the setting in a systemd unit.
func hasControl(text string) bool {
	return strings.ContainsFunc(text, unicode.IsControl)
}

// makeServiceLogDir makes the directory for the logs of the login service, where the other commands look for them.
func makeServiceLogDir(homeDir string) (string, error) {
	logDir, err := daemonLogsPath(graftStateHome(homeDir), ServerRoleLocal)
	if err != nil {
		return "", err
	}

	return logDir, errors.Wrap(os.MkdirAll(logDir, DirPerms))
}
