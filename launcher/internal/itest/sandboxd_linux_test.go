//go:build linux

package itest

import (
	"encoding/base64"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/JMBugarin/trialpool/launcher/internal/sandboxd"
)

// The sandbox-router wiring (DESIGN.md, 10.1): the trusted init container
// publishes the Pod's token digest, and boot starts sandboxd at most once
// per Pod with that digest.

var testSeed = func() []byte {
	seed := make([]byte, sandboxd.SeedLen)
	for i := range seed {
		seed[i] = byte(i)
	}
	return seed
}()

func tokenCmd(t *testing.T, env []string, args ...string) *exec.Cmd {
	t.Helper()
	c := exec.Command(bin, append([]string{"sandboxd-token"}, args...)...)
	c.Env = env
	c.Dir = workDir
	return c
}

func TestSandboxdTokenPublishesTheDigest(t *testing.T) {
	dir := t.TempDir()
	seedFile := filepath.Join(dir, "seed")
	must(os.WriteFile(seedFile, []byte(base64.RawURLEncoding.EncodeToString(testSeed)+"\n"), 0o400))
	env := []string{"TRIALPOOL_POD_UID_FILE=" + uidFile, "TRIALPOOL_CONTAINER_NAME=task"}
	out := filepath.Join(dir, "digest")

	if b, err := tokenCmd(t, env, "--seed", seedFile, "--out", out).CombinedOutput(); err != nil {
		t.Fatalf("sandboxd-token: %v %q", err, b)
	}
	got, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	if want := sandboxd.Digest(sandboxd.Token(testSeed, podUID, "task")); string(got) != want {
		t.Errorf("digest %q, want %q", got, want)
	}
	if st, err := os.Stat(out); err != nil || st.Mode().Perm() != 0o444 {
		t.Errorf("digest file mode: %v %v", st.Mode(), err)
	}
	// Exclusive creation: an existing file is never replaced.
	if b, err := tokenCmd(t, env, "--seed", seedFile, "--out", out).CombinedOutput(); exitCode(err) != 1 {
		t.Errorf("second run: %v %q", err, b)
	}
	// Nor is a link followed, even a dangling one.
	link, target := filepath.Join(dir, "link"), filepath.Join(dir, "target")
	must(os.Symlink(target, link))
	if b, err := tokenCmd(t, env, "--seed", seedFile, "--out", link).CombinedOutput(); exitCode(err) != 1 {
		t.Errorf("output through a link: %v %q", err, b)
	}
	if _, err := os.Lstat(target); err == nil {
		t.Error("sandboxd-token wrote through a link")
	}

	bad := filepath.Join(dir, "bad-seed")
	must(os.WriteFile(bad, []byte(base64.StdEncoding.EncodeToString(testSeed)), 0o400))
	cases := map[string]struct {
		env  []string
		args []string
		code int
	}{
		"padded seed":       {env, []string{"--seed", bad, "--out", filepath.Join(dir, "a")}, 1},
		"no container name": {env[:1], []string{"--seed", seedFile, "--out", filepath.Join(dir, "b")}, 1},
		"no Pod UID file":   {[]string{"TRIALPOOL_POD_UID_FILE=" + filepath.Join(dir, "none"), env[1]}, []string{"--seed", seedFile, "--out", filepath.Join(dir, "c")}, 1},
		"missing seed":      {env, []string{"--seed", filepath.Join(dir, "none"), "--out", filepath.Join(dir, "d")}, 1},
		"no output":         {env, []string{"--seed", seedFile}, 2},
		"extra argument":    {env, []string{"--seed", seedFile, "--out", filepath.Join(dir, "e"), "x"}, 2},
	}
	for name, c := range cases {
		b, err := tokenCmd(t, c.env, c.args...).CombinedOutput()
		if exitCode(err) != c.code {
			t.Errorf("%s: exit %v, want %d: %q", name, err, c.code, b)
		}
	}
	for _, name := range []string{"a", "b", "c", "d", "e"} {
		if _, err := os.Lstat(filepath.Join(dir, name)); err == nil {
			t.Errorf("a failed run created %s", name)
		}
	}
}

func sandboxdBootCmd(t *testing.T, digestFile, stateDir string, argv ...string) *exec.Cmd {
	t.Helper()
	args := []string{"boot", "--sandboxd-auth", digestFile, "--sandboxd-state", stateDir, "--"}
	c := exec.Command(bin, append(args, argv...)...)
	c.Env = []string{"PATH=/usr/bin:/bin", "TRIALPOOL_INSTANCE_DIR=" + bootDir(t)}
	c.Dir = workDir
	return c
}

func TestBootStartsSandboxdOnceWithTheDigest(t *testing.T) {
	dir := t.TempDir()
	digest := sandboxd.Digest(sandboxd.Token(testSeed, podUID, "task"))
	digestFile := filepath.Join(dir, "digest")
	must(os.WriteFile(digestFile, []byte(digest), 0o444))
	state := filepath.Join(dir, "state")
	must(os.Mkdir(state, 0o700))
	// The program stands in for sandboxd and prints the arguments it got.
	program := []string{"sh", "-c", `printf '%s\n' "$@"`, "sandboxd", "--grpc-port=9090"}

	out, err := sandboxdBootCmd(t, digestFile, state, program...).Output()
	if err != nil {
		t.Fatalf("boot: %v", err)
	}
	if want := "--grpc-port=9090\n--auth-token-sha256=" + digest + "\n"; string(out) != want {
		t.Errorf("program arguments %q, want %q", out, want)
	}
	if st, err := os.Lstat(filepath.Join(state, sandboxd.StartedName)); err != nil || st.Mode().Perm() != 0o400 {
		t.Errorf("start marker: %v %v", st, err)
	}

	// A second boot in the same Pod (same state directory) starts nothing.
	again := sandboxdBootCmd(t, digestFile, state, program...)
	var stderr strings.Builder
	again.Stderr = &stderr
	out, err = again.Output()
	if exitCode(err) != 1 || len(out) != 0 || !strings.Contains(stderr.String(), "already started") {
		t.Errorf("second boot: exit %v, stdout %q, stderr %q", err, out, stderr.String())
	}
}

func TestBootRefusesABadSandboxdSetup(t *testing.T) {
	dir := t.TempDir()
	good := filepath.Join(dir, "digest")
	must(os.WriteFile(good, []byte(sandboxd.Digest("x")), 0o444))
	for name, content := range map[string]string{
		"upper case":       strings.ToUpper(sandboxd.Digest("x")),
		"trailing newline": sandboxd.Digest("x") + "\n",
		"short":            sandboxd.Digest("x")[:63],
		"empty":            "",
	} {
		file := filepath.Join(dir, strings.ReplaceAll(name, " ", "-"))
		must(os.WriteFile(file, []byte(content), 0o444))
		state := filepath.Join(dir, "state-"+filepath.Base(file))
		must(os.Mkdir(state, 0o700))
		b, err := sandboxdBootCmd(t, file, state, "true").CombinedOutput()
		if exitCode(err) != 1 {
			t.Errorf("%s: exit %v %q", name, err, b)
		}
		if _, err := os.Lstat(filepath.Join(state, sandboxd.StartedName)); err == nil {
			t.Errorf("%s: marked started without a valid digest", name)
		}
	}
	state := filepath.Join(dir, "state")
	must(os.Mkdir(state, 0o700))
	for name, args := range map[string][]string{
		"auth without state": {"boot", "--sandboxd-auth", good, "--", "true"},
		"state without auth": {"boot", "--sandboxd-state", state, "--", "true"},
		"no program":         {"boot", "--sandboxd-auth", good, "--sandboxd-state", state, "--"},
		"unknown option":     {"boot", "--sandboxd", good, "--", "true"},
		"missing value":      {"boot", "--sandboxd-auth"},
	} {
		c := exec.Command(bin, args...)
		c.Env = []string{"PATH=/usr/bin:/bin", "TRIALPOOL_INSTANCE_DIR=" + bootDir(t)}
		if b, err := c.CombinedOutput(); exitCode(err) != 2 {
			t.Errorf("%s: exit %v %q", name, err, b)
		}
	}
	if _, err := os.Lstat(filepath.Join(state, sandboxd.StartedName)); err == nil {
		t.Error("a refused boot marked sandboxd started")
	}
}
