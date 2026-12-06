//go:build linux

package itest

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

func bootCmd(t *testing.T, instDir string, argv ...string) *exec.Cmd {
	t.Helper()
	c := exec.Command(bin, append([]string{"boot", "--"}, argv...)...)
	c.Env = []string{"PATH=/usr/bin:/bin", "TRIALPOOL_INSTANCE_DIR=" + instDir}
	c.Dir = workDir
	return c
}

// bootRoot holds boot's instance state in the container's root layer: boot
// refuses state under a mount, and gVisor mounts a tmpfs at /tmp.
const bootRoot = "/.tp-itest-boot"

// bootDir returns a fresh instance-state path that does not exist yet.
func bootDir(t *testing.T) string {
	t.Helper()
	if err := os.MkdirAll(bootRoot, 0o755); err != nil {
		t.Fatal(err)
	}
	d, err := os.MkdirTemp(bootRoot, "boot-")
	if err != nil {
		t.Fatal(err)
	}
	return filepath.Join(d, "instance")
}

func exitCode(err error) int {
	var ee *exec.ExitError
	if errors.As(err, &ee) {
		return ee.ExitCode()
	}
	if err != nil {
		return -1
	}
	return 0
}

func TestBootNonceAndExit(t *testing.T) {
	dir := bootDir(t)
	c := bootCmd(t, dir, "sh", "-c", `pwd; wc -c < "$TRIALPOOL_INSTANCE_DIR/nonce"; exit 7`)
	var stderr strings.Builder
	c.Stderr = &stderr
	out, err := c.Output()
	if exitCode(err) != 7 {
		t.Fatalf("exit %v, output %q, stderr %q", err, out, stderr.String())
	}
	if string(out) != workDir+"\n32\n" {
		t.Fatalf("output %q", out)
	}
	for p, mode := range map[string]os.FileMode{dir: 0o700 | os.ModeDir, filepath.Join(dir, "nonce"): 0o400} {
		st, err := os.Lstat(p)
		if err != nil || st.Mode() != mode {
			t.Fatalf("%s: %v %v", p, st.Mode(), err)
		}
	}
	// A second boot against the same state refuses to reuse it.
	c = bootCmd(t, dir, "true")
	if out, err := c.CombinedOutput(); exitCode(err) != 1 {
		t.Fatalf("reused instance dir: %v %q", err, out)
	}
	// A symlinked path is refused too.
	link := bootDir(t)
	os.Symlink(filepath.Join(filepath.Dir(link), "target"), link)
	if out, err := bootCmd(t, link, "true").CombinedOutput(); exitCode(err) != 1 {
		t.Fatalf("followed a symlink: %v %q", err, out)
	}
}

func TestBootSignalsAndStatus(t *testing.T) {
	c := bootCmd(t, bootDir(t), "sh", "-c", "kill -TERM $$")
	if err := c.Run(); exitCode(err) != 128+15 {
		t.Fatalf("exit %v", err)
	}
	// TERM to boot reaches the program.
	c = bootCmd(t, bootDir(t), "sh", "-c", "trap 'exit 42' TERM; echo ready; while :; do sleep 0.1; done")
	stdout, _ := c.StdoutPipe()
	if err := c.Start(); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 6)
	if _, err := stdout.Read(buf); err != nil || string(buf) != "ready\n" {
		t.Fatalf("read %q %v", buf, err)
	}
	c.Process.Signal(syscall.SIGTERM)
	if err := c.Wait(); exitCode(err) != 42 {
		t.Fatalf("exit %v", err)
	}
	// Unknown program.
	if err := bootCmd(t, bootDir(t), "trialpool-missing").Run(); exitCode(err) != 127 {
		t.Fatalf("exit %v", err)
	}
}

func TestBootReapsOrphans(t *testing.T) {
	script := `sh -c "sleep 0.2 &" ; sleep 1
for s in /proc/[0-9]*/status; do
  if grep -q '^State:.Z' "$s" 2>/dev/null && grep -q "^PPid:.$PPID\$" "$s" 2>/dev/null; then echo zombie; fi
done; echo checked`
	out, err := bootCmd(t, bootDir(t), "sh", "-c", script).Output()
	if err != nil || string(out) != "checked\n" {
		t.Fatalf("%v %q", err, out)
	}
}

func TestBootPause(t *testing.T) {
	c := bootCmd(t, bootDir(t))
	if err := c.Start(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(300 * time.Millisecond)
	c.Process.Signal(syscall.SIGTERM)
	if err := c.Wait(); err != nil {
		t.Fatalf("pause exit %v", err)
	}
}

func TestInstall(t *testing.T) {
	d := scratch(t)
	dest := filepath.Join(d, "launcher")
	out, err := exec.Command(bin, "install", dest).CombinedOutput()
	if err != nil {
		t.Fatalf("%v %q", err, out)
	}
	src, _ := os.ReadFile(bin)
	got, _ := os.ReadFile(dest)
	sum := sha256.Sum256(src)
	if !bytes.Equal(src, got) || string(out) != "installed sha256:"+hex.EncodeToString(sum[:])+"\n" {
		t.Fatalf("copy differs or output %q", out)
	}
	if st, _ := os.Stat(dest); st.Mode() != 0o555 {
		t.Fatalf("mode %v", st.Mode())
	}
	if out, err := exec.Command(bin, "install", "relative").CombinedOutput(); exitCode(err) != 2 {
		t.Fatalf("relative dest: %v %q", err, out)
	}
}

func TestInstallScorer(t *testing.T) {
	const root = "/.trialpool-scorer"
	os.RemoveAll(root)
	if err := os.Mkdir(root, 0o700); err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(root)
	put := func(rel, content string) error {
		c := exec.Command(bin, "install-scorer", rel)
		c.Stdin = strings.NewReader(content)
		out, err := c.CombinedOutput()
		if err != nil {
			return errors.New(err.Error() + ": " + string(out))
		}
		return nil
	}
	if err := put("tests/score.py", "print(1)\n"); err != nil {
		t.Fatal(err)
	}
	for p, mode := range map[string]os.FileMode{"tests": 0o700 | os.ModeDir, "tests/score.py": 0o600} {
		st, err := os.Lstat(filepath.Join(root, p))
		if err != nil || st.Mode() != mode {
			t.Fatalf("%s: %v %v", p, st.Mode(), err)
		}
	}
	if b, _ := os.ReadFile(filepath.Join(root, "tests/score.py")); string(b) != "print(1)\n" {
		t.Fatalf("content %q", b)
	}
	for _, rel := range []string{"../x", "/abs", "a//b", "a/./b", ""} {
		if err := put(rel, "x"); err == nil {
			t.Fatalf("accepted %q", rel)
		}
	}
	// A symlinked component is never followed.
	os.Symlink("/tmp", filepath.Join(root, "link"))
	if err := put("link/x", "x"); err == nil {
		t.Fatal("followed a symlink")
	}
	// A directory that another user could write is refused.
	os.Mkdir(filepath.Join(root, "loose"), 0o755)
	if err := put("loose/x", "x"); err == nil {
		t.Fatal("accepted a 0755 directory")
	}
	// Non-root callers are refused.
	c := exec.Command(bin, "install-scorer", "tests/other.py")
	c.SysProcAttr = &syscall.SysProcAttr{Credential: &syscall.Credential{Uid: 65534, Gid: 65534}}
	c.Stdin = strings.NewReader("x")
	if err := c.Run(); err == nil {
		t.Fatal("non-root install succeeded")
	}
}

// TestBootRefusesStateOnAMount spells a path on /dev, a mount in every
// runtime, in ways a textual comparison would miss.
func TestBootRefusesStateOnAMount(t *testing.T) {
	const target = "/dev/tp-itest-instance"
	via := filepath.Join(filepath.Dir(bootDir(t)), "via")
	if err := os.Symlink("/dev", via); err != nil {
		t.Fatal(err)
	}
	for _, dir := range []string{
		target,
		"/" + target,
		"/./dev/tp-itest-instance",
		"/dev/../dev/tp-itest-instance",
		target + "/",
		filepath.Join(via, "tp-itest-instance"),
	} {
		out, err := bootCmd(t, dir, "true").CombinedOutput()
		if exitCode(err) != 1 {
			t.Errorf("%q: exit %v, output %q", dir, err, out)
		}
		if _, err := os.Lstat(target); err == nil {
			os.RemoveAll(target)
			t.Errorf("%q: boot created its state on a mount", dir)
		}
	}
}
