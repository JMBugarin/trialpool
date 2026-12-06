// Package config reads the launcher's deployment settings. The trusted
// template sets them in the task container's environment; no caller data
// reaches the launcher this way.
package config

import (
	"fmt"
	"os"
	"path"
	"regexp"
	"strings"

	"github.com/JMBugarin/trialpool/launcher/internal/users"
)

// Environment variable names.
const (
	EnvContainerName = "TRIALPOOL_CONTAINER_NAME"
	EnvPodUIDFile    = "TRIALPOOL_POD_UID_FILE"
	EnvInstanceDir   = "TRIALPOOL_INSTANCE_DIR"
	EnvExtraGIDs     = "TRIALPOOL_EXTRA_GIDS"
)

// Defaults.
const (
	DefaultPodUIDFile  = "/.trialpool-meta/uid"
	DefaultInstanceDir = "/.trialpool-instance"
)

// Config holds the deployment settings.
type Config struct {
	// ContainerName is the task container's name in the Pod.
	ContainerName string
	// PodUIDFile is the Downward API file holding metadata.uid.
	PodUIDFile string
	// InstanceDir holds the per-incarnation nonce written by boot.
	InstanceDir string
	// ExtraGIDs are the Pod-level groups (supplementalGroups, fsGroup)
	// added to every explicit account's group set.
	ExtraGIDs []uint32
}

var dnsLabel = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$`)

// FromEnv reads and validates the settings. needContainer is false for
// boot, which only writes the nonce.
func FromEnv(needContainer bool) (Config, error) {
	c := Config{
		ContainerName: os.Getenv(EnvContainerName),
		PodUIDFile:    getenv(EnvPodUIDFile, DefaultPodUIDFile),
		InstanceDir:   getenv(EnvInstanceDir, DefaultInstanceDir),
	}
	if needContainer && !dnsLabel.MatchString(c.ContainerName) {
		return Config{}, fmt.Errorf("%s is not a container name", EnvContainerName)
	}
	for _, p := range []string{c.PodUIDFile, c.InstanceDir} {
		// A clean path is also what the instance mount check compares.
		if !strings.HasPrefix(p, "/") || strings.ContainsRune(p, 0) || path.Clean(p) != p || p == "/" {
			return Config{}, fmt.Errorf("settings paths must be clean absolute paths below /")
		}
	}
	if s := os.Getenv(EnvExtraGIDs); s != "" {
		for _, f := range strings.Split(s, ",") {
			g, ok := users.ParseID(f)
			if !ok {
				return Config{}, fmt.Errorf("%s has a bad group ID", EnvExtraGIDs)
			}
			c.ExtraGIDs = append(c.ExtraGIDs, g)
		}
	}
	return c, nil
}

func getenv(k, def string) string {
	if v, ok := os.LookupEnv(k); ok {
		return v
	}
	return def
}
