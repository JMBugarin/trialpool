package config

import "testing"

func TestSettingsPathsAreClean(t *testing.T) {
	t.Setenv(EnvContainerName, "task")
	t.Setenv(EnvPodUIDFile, "/.trialpool-meta/uid")
	for _, dir := range []string{"/x/.trialpool-instance", "/.trialpool-instance"} {
		t.Setenv(EnvInstanceDir, dir)
		if _, err := FromEnv(true); err != nil {
			t.Fatalf("%q: %v", dir, err)
		}
	}
	for _, dir := range []string{"", "/", "rel", "//dev/x", "/a/./b", "/a/../b", "/a/", "/a//b"} {
		t.Setenv(EnvInstanceDir, dir)
		if _, err := FromEnv(true); err == nil {
			t.Fatalf("accepted %q", dir)
		}
	}
}
