//go:build linux

package itest

import (
	"bytes"
	"crypto/rand"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/JMBugarin/trialpool/launcher/internal/proto"
)

func TestExecEcho(t *testing.T) {
	o := run(t, proto.ModeExec, spec{argv: []string{"/bin/echo", "hello", ""}}, runOpts{})
	wantExit(t, o, 0)
	if o.out.String() != "hello \n" {
		t.Fatalf("stdout %q", o.out.String())
	}
	if o.res.Cleanup != nil || o.res.Error != nil || o.res.Signal != nil {
		t.Fatalf("unexpected fields: %s", describe(o.res))
	}
}

func TestExecPathSearch(t *testing.T) {
	o := run(t, proto.ModeExec, spec{argv: []string{"echo", "found"}}, runOpts{})
	wantExit(t, o, 0)
	if o.out.String() != "found\n" {
		t.Fatalf("stdout %q", o.out.String())
	}
}

func TestExecStdin(t *testing.T) {
	o := run(t, proto.ModeExec, spec{argv: []string{"cat"}}, runOpts{stdin: []byte("abc\x00def")})
	wantExit(t, o, 0)
	if o.out.String() != "abc\x00def" {
		t.Fatalf("stdout %q", o.out.String())
	}
}

func TestExecEmptyStdin(t *testing.T) {
	o := run(t, proto.ModeExec, spec{argv: []string{"cat"}}, runOpts{})
	wantExit(t, o, 0)
	if o.out.Len() != 0 {
		t.Fatalf("stdout %q", o.out.String())
	}
}

// TestExecLargeStdin pushes 10 MiB through cat in both directions under the
// credit window.
func TestExecLargeStdin(t *testing.T) {
	in := make([]byte, 10<<20)
	rand.Read(in)
	o := run(t, proto.ModeExec, spec{argv: []string{"cat"}}, runOpts{stdin: in})
	wantExit(t, o, 0)
	if !bytes.Equal(o.out.Bytes(), in) {
		t.Fatalf("stdout differs: got %d bytes, want %d", o.out.Len(), len(in))
	}
}

// TestExecStdinClosedEarly checks that input to a child that stops reading is
// discarded and credited, so a large send still completes.
func TestExecStdinClosedEarly(t *testing.T) {
	in := make([]byte, 12<<20)
	o := run(t, proto.ModeExec, spec{argv: []string{"sh", "-c", "exec 0<&-; sleep 3; echo closed"}}, runOpts{stdin: in})
	wantExit(t, o, 0)
	if o.out.String() != "closed\n" || o.sendErr != nil {
		t.Fatalf("stdout %q, input error %v", o.out.String(), o.sendErr)
	}
}

func TestExecExitCodeAndStderr(t *testing.T) {
	o := run(t, proto.ModeExec, spec{argv: []string{"sh", "-c", "echo out; echo err >&2; exit 3"}}, runOpts{})
	wantExit(t, o, 3)
	if o.out.String() != "out\n" || o.errb.String() != "err\n" {
		t.Fatalf("stdout %q stderr %q", o.out.String(), o.errb.String())
	}
}

func TestExecOrdinaryCodes(t *testing.T) {
	for _, code := range []int{124, 137, 143, 255} {
		o := run(t, proto.ModeExec, spec{argv: []string{"sh", "-c", "exit " + strconv.Itoa(code)}}, runOpts{})
		wantExit(t, o, code)
	}
}

func TestExecSignaled(t *testing.T) {
	o := run(t, proto.ModeExec, spec{argv: []string{"sh", "-c", "echo x; kill -TERM $$"}}, runOpts{})
	wantStatus(t, o, proto.StatusSignaled)
	if *o.res.Signal != int(syscall.SIGTERM) || o.res.Effects != proto.EffectsPossible {
		t.Fatalf("result %s", describe(o.res))
	}
}

// TestExecSilentSelfKill is R3-2: a program that kills itself or crashes
// before any output is still signaled, because its comm proves execve
// committed.
func TestExecSilentSelfKill(t *testing.T) {
	for _, c := range []struct {
		name string
		sig  syscall.Signal
	}{{"KILL", syscall.SIGKILL}, {"SEGV", syscall.SIGSEGV}} {
		o := run(t, proto.ModeExec, spec{argv: []string{"sh", "-c", "kill -" + c.name + " $$"}}, runOpts{})
		wantStatus(t, o, proto.StatusSignaled)
		if *o.res.Signal != int(c.sig) || o.out.Len() != 0 {
			t.Fatalf("%s: result %s", c.name, describe(o.res))
		}
	}
}

func TestExecNotFound(t *testing.T) {
	o := run(t, proto.ModeExec, spec{argv: []string{"trialpool-no-such-command"}}, runOpts{})
	wantError(t, o, proto.KindNotFound, int(syscall.ENOENT), proto.EffectsNone)
	o = run(t, proto.ModeExec, spec{argv: []string{"/nonexistent/cmd"}}, runOpts{})
	wantError(t, o, proto.KindNotFound, int(syscall.ENOENT), proto.EffectsNone)
}

func TestExecNoExec(t *testing.T) {
	o := run(t, proto.ModeExec, spec{argv: []string{"/etc/passwd"}}, runOpts{})
	wantError(t, o, proto.KindNoExec, int(syscall.EACCES), proto.EffectsNone)
}

func TestExecENOEXEC(t *testing.T) {
	p := filepath.Join(workDir, "garbage")
	if err := os.WriteFile(p, []byte("\x00\x01\x02 not a program\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	o := run(t, proto.ModeExec, spec{argv: []string{p}}, runOpts{})
	wantError(t, o, proto.KindExec, int(syscall.ENOEXEC), proto.EffectsNone)
	if o.res.Error.Syscall == nil || *o.res.Error.Syscall != "execve" {
		t.Fatalf("syscall: %s", describe(o.res))
	}
}

func TestExecCwd(t *testing.T) {
	base, err := os.MkdirTemp(workDir, "cwd-")
	if err != nil {
		t.Fatal(err)
	}
	os.Chmod(base, 0o755)
	if err := os.Mkdir(filepath.Join(base, "sub"), 0o755); err != nil {
		t.Fatal(err)
	}
	// Relative CWD resolves against WORKDIR; absent CWD uses WORKDIR.
	o := run(t, proto.ModeExec, spec{argv: []string{"pwd"}, workdir: base, cwd: ptr("sub")}, runOpts{})
	wantExit(t, o, 0)
	if strings.TrimSpace(o.out.String()) != filepath.Join(base, "sub") {
		t.Fatalf("pwd %q", o.out.String())
	}
	o = run(t, proto.ModeExec, spec{argv: []string{"pwd"}, workdir: base}, runOpts{})
	wantExit(t, o, 0)
	if strings.TrimSpace(o.out.String()) != base {
		t.Fatalf("pwd %q", o.out.String())
	}
	o = run(t, proto.ModeExec, spec{argv: []string{"pwd"}, workdir: base, cwd: ptr("missing")}, runOpts{})
	wantError(t, o, proto.KindCwd, int(syscall.ENOENT), proto.EffectsNone)
	o = run(t, proto.ModeExec, spec{argv: []string{"pwd"}, workdir: base, cwd: ptr("/etc/passwd")}, runOpts{})
	wantError(t, o, proto.KindCwd, int(syscall.ENOTDIR), proto.EffectsNone)
	o = run(t, proto.ModeExec, spec{argv: []string{"pwd"}, cwd: ptr("/root")}, runOpts{user: "nobody"})
	wantError(t, o, proto.KindCwd, int(syscall.EACCES), proto.EffectsNone)
}

func TestExecEnv(t *testing.T) {
	o := run(t, proto.ModeExec, spec{
		argv: []string{"sh", "-c", `printf '%s|%s|%s|%s' "$FOO" "$EMPTY" "$HOME" "$PATH"`},
		env:  []string{"FOO=a=b", "EMPTY=", "HOME=/override"},
	}, runOpts{})
	wantExit(t, o, 0)
	if o.out.String() != "a=b||/override|/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin" {
		t.Fatalf("env %q", o.out.String())
	}
	// An explicit account gets HOME from passwd unless the caller sets it.
	o = run(t, proto.ModeExec, spec{argv: []string{"sh", "-c", `printf '%s' "$HOME"`}}, runOpts{user: "tpuser"})
	wantExit(t, o, 0)
	if o.out.String() != "/home/tpuser" {
		t.Fatalf("HOME %q", o.out.String())
	}
	// The caller's PATH drives lookup.
	o = run(t, proto.ModeExec, spec{argv: []string{"echo"}, env: []string{"PATH=/nonexistent"}}, runOpts{})
	wantError(t, o, proto.KindNotFound, int(syscall.ENOENT), proto.EffectsNone)
}

// TestExecTimeout escapes the process group twice and checks that cleanup
// still finds and kills everything.
func TestExecTimeout(t *testing.T) {
	eachBuild(t, func(t *testing.T, so serveOpts) {
		marker := "tp-timeout-" + strconv.FormatInt(time.Now().UnixNano(), 36)
		// A setsid'd grandchild, a double-forked orphan, and a nested chain
		// whose middle process exits early.
		script := `setsid bash -c 'exec -a ` + marker + ` sleep 1000' & (bash -c 'exec -a ` + marker + ` sleep 1000' &) ;` +
			` bash -c '(setsid bash -c "exec -a ` + marker + ` sleep 1000" &) ; exec -a ` + marker + ` sleep 1000' & echo up; exec -a ` + marker + ` sleep 1000`
		o := run(t, proto.ModeExec, spec{argv: []string{"bash", "-c", script}, timeoutMS: 1500}, runOpts{serve: so})
		wantStatus(t, o, proto.StatusTimeout)
		wantVerified(t, o)
		if o.res.Effects != proto.EffectsPossible || o.out.String() != "up\n" {
			t.Fatalf("result %s stdout %q", describe(o.res), o.out.String())
		}
		if n := liveWithMarker(marker); n != 0 {
			t.Fatalf("%d processes survived", n)
		}
	})
}

// TestExecTimeoutIgnoresTerm needs the KILL phase.
func TestExecTimeoutIgnoresTerm(t *testing.T) {
	o := run(t, proto.ModeExec, spec{argv: []string{"sh", "-c", "trap '' TERM; while :; do sleep 1; done"}, timeoutMS: 500}, runOpts{})
	wantStatus(t, o, proto.StatusTimeout)
	wantVerified(t, o)
	if o.elapsed < 5*time.Second || o.elapsed > 15*time.Second {
		t.Fatalf("took %v; TERM grace is 5 s", o.elapsed)
	}
}

// TestFallbackBuildIsForced guards the -X symbol path: the linker ignores
// an unknown one silently.
func TestFallbackBuildIsForced(t *testing.T) {
	o := run(t, proto.ModeExec, spec{argv: []string{"true"}}, runOpts{serve: serveOpts{bin: binFallback}})
	wantExit(t, o, 0)
	if !strings.Contains(o.stderr, "containment fallbacks forced (pidfd,children)") {
		t.Fatalf("fallback build is not forced; stderr %q", o.stderr)
	}
	o = run(t, proto.ModeExec, spec{argv: []string{"true"}}, runOpts{})
	if strings.Contains(o.stderr, "fallbacks forced") {
		t.Fatal("release build reports forced fallbacks")
	}
}

func TestExecCancel(t *testing.T) {
	eachBuild(t, func(t *testing.T, so serveOpts) {
		o := run(t, proto.ModeExec, spec{argv: []string{"sleep", "1000"}}, runOpts{
			serve:  so,
			noEnd:  true,
			during: func(h *host, _ uint32) { h.send(proto.FrameCancel, nil) },
		})
		wantStatus(t, o, proto.StatusCancelled)
		wantVerified(t, o)
	})
}

func TestExecHostEOF(t *testing.T) {
	o := run(t, proto.ModeExec, spec{argv: []string{"sleep", "1000"}}, runOpts{
		noEnd:  true,
		during: func(h *host, _ uint32) { h.closeInput() },
	})
	wantStatus(t, o, proto.StatusCancelled)
	wantVerified(t, o)
}

func TestExecBudgetDeadline(t *testing.T) {
	o := run(t, proto.ModeExec, spec{argv: []string{"sleep", "1000"}, budgetMS: 1000}, runOpts{})
	wantError(t, o, proto.KindDeadline, 0, proto.EffectsPossible)
	wantVerified(t, o)
}

// TestExecDrain: a background process holding stdout does not delay the
// result past the 2 s drain, and is left running as Docker does.
func TestExecDrain(t *testing.T) {
	marker := "tp-drain-" + strconv.FormatInt(time.Now().UnixNano(), 36)
	o := run(t, proto.ModeExec, spec{argv: []string{"bash", "-c", "(exec -a " + marker + " sleep 30) & echo done"}}, runOpts{})
	wantExit(t, o, 0)
	if o.out.String() != "done\n" {
		t.Fatalf("stdout %q", o.out.String())
	}
	if o.elapsed > 8*time.Second {
		t.Fatalf("result took %v", o.elapsed)
	}
	if o.res.Cleanup != nil {
		t.Fatalf("ordinary exit attempted containment: %s", describe(o.res))
	}
	if liveWithMarker(marker) == 0 {
		t.Fatal("background process did not survive an ordinary exit")
	}
	killMarker(marker)
}

func killMarker(marker string) {
	ents, _ := os.ReadDir("/proc")
	for _, e := range ents {
		pid, err := strconv.Atoi(e.Name())
		if err != nil {
			continue
		}
		cmd, _ := os.ReadFile("/proc/" + e.Name() + "/cmdline")
		if bytes.Contains(cmd, []byte(marker)) {
			syscall.Kill(pid, syscall.SIGKILL)
		}
	}
}

const zombieLeaderC = `#include <pthread.h>
#include <stdio.h>
#include <unistd.h>
static void *spin(void *a) { for (;;) pause(); return a; }
int main(void) {
	pthread_t t;
	if (pthread_create(&t, 0, spin, 0)) return 1;
	puts("ready");
	fflush(stdout);
	pthread_exit(0); /* the leader becomes a zombie; the process runs on */
}
`

// zombieLeader builds a program whose main thread exits while another
// thread keeps running. It needs a C compiler.
func zombieLeader(t *testing.T, name string) string {
	t.Helper()
	cc, err := exec.LookPath("cc")
	if err != nil {
		t.Skip("no C compiler")
	}
	src := filepath.Join(workDir, "zl.c")
	os.WriteFile(src, []byte(zombieLeaderC), 0o644)
	out := filepath.Join(workDir, name)
	if b, err := exec.Command(cc, "-pthread", "-o", out, src).CombinedOutput(); err != nil {
		t.Fatalf("cc: %v %s", err, b)
	}
	return out
}

// TestExecZombieLeaderEscapes: a process whose leader thread is a zombie
// still runs, and containment must find and kill it even outside the group.
func TestExecZombieLeaderEscapes(t *testing.T) {
	eachBuild(t, func(t *testing.T, so serveOpts) {
		name := "tp-zl-" + strconv.FormatInt(time.Now().UnixNano(), 36)
		zl := zombieLeader(t, name)
		o := run(t, proto.ModeExec, spec{argv: []string{"bash", "-c", "setsid " + zl + "; sleep 1000"}, timeoutMS: 1500}, runOpts{serve: so})
		wantStatus(t, o, proto.StatusTimeout)
		wantVerified(t, o)
		if o.out.String() != "ready\n" {
			t.Fatalf("stdout %q", o.out.String())
		}
		if n := liveWithMarker(name); n != 0 {
			t.Fatalf("%d zombie-leader processes survived", n)
		}
	})
}

func idOutput(t *testing.T, o *outcome) (uid int, groups []int, nnp string) {
	t.Helper()
	wantExit(t, o, 0)
	lines := strings.Split(strings.TrimSpace(o.out.String()), "\n")
	if len(lines) != 3 {
		t.Fatalf("output %q", o.out.String())
	}
	uid, _ = strconv.Atoi(lines[0])
	for _, g := range strings.Fields(lines[1]) {
		n, _ := strconv.Atoi(g)
		groups = append(groups, n)
	}
	slices.Sort(groups)
	return uid, slices.Compact(groups), strings.TrimSpace(strings.TrimPrefix(lines[2], "NoNewPrivs:"))
}

var idArgv = []string{"sh", "-c", "id -u; id -G; grep NoNewPrivs /proc/self/status"}

func TestExecUsers(t *testing.T) {
	cases := []struct {
		user   string
		nnp    *bool
		env    []string
		uid    int
		groups []int
		nnpOut string
	}{
		{user: "", uid: 0, groups: []int{0}, nnpOut: "0"},
		{user: "root", uid: 0, groups: []int{0}, nnpOut: "0"},
		{user: "root", nnp: ptr(true), uid: 0, groups: []int{0}, nnpOut: "1"},
		{user: "nobody", uid: 65534, groups: []int{65534}, nnpOut: "1"},
		{user: "tpuser", uid: 1001, groups: []int{1001, 1500}, nnpOut: "1"},
		{user: "1001", uid: 1001, groups: []int{1001, 1500}, nnpOut: "1"},
		{user: "tpuser", nnp: ptr(false), uid: 1001, groups: []int{1001, 1500}, nnpOut: "0"},
		// R3-1: pod-level supplementary groups apply to every account.
		{user: "tpuser", env: []string{"TRIALPOOL_EXTRA_GIDS=2000,1500"}, uid: 1001, groups: []int{1001, 1500, 2000}, nnpOut: "1"},
	}
	for _, c := range cases {
		t.Run(c.user+"/"+strings.Join(c.env, ","), func(t *testing.T) {
			so := serveOpts{}
			if c.env != nil {
				so.env = append(append([]string{}, rootEnv...), c.env...)
			}
			o := run(t, proto.ModeExec, spec{argv: idArgv}, runOpts{user: c.user, nnp: c.nnp, serve: so})
			uid, groups, nnp := idOutput(t, o)
			if uid != c.uid || !slices.Equal(groups, c.groups) || nnp != c.nnpOut {
				t.Fatalf("uid %d groups %v nnp %s; want %d %v %s", uid, groups, nnp, c.uid, c.groups, c.nnpOut)
			}
		})
	}
}

func TestExecUserUnsupported(t *testing.T) {
	for _, user := range []string{"no-such-user", "4242", "-1", "root\nx"} {
		o := run(t, proto.ModeExec, spec{argv: []string{"true"}}, runOpts{user: user})
		if o.started {
			t.Fatalf("%q: started", user)
		}
		wantError(t, o, proto.KindUserNotSupported, 0, proto.EffectsNone)
	}
}

// TestExecNonRootServe runs stage 0 as tpuser, as a contract-mode container
// that starts natively as non-root would.
func TestExecNonRootServe(t *testing.T) {
	env, ins := newInstance(1001, 1001)
	so := serveOpts{env: env, ins: &ins, cred: &syscall.Credential{Uid: 1001, Gid: 1001, Groups: []uint32{1500}}}
	for _, user := range []string{"", "tpuser", "1001"} {
		o := run(t, proto.ModeExec, spec{argv: idArgv}, runOpts{user: user, serve: so, nnp: ptr(true)})
		uid, groups, _ := idOutput(t, o)
		if uid != 1001 || !slices.Equal(groups, []int{1001, 1500}) {
			t.Fatalf("%q: uid %d groups %v", user, uid, groups)
		}
	}
	// Switching accounts needs authority this stage 0 lacks.
	for _, user := range []string{"root", "nobody"} {
		o := run(t, proto.ModeExec, spec{argv: idArgv}, runOpts{user: user, serve: so})
		wantError(t, o, proto.KindUserNotSupported, 0, proto.EffectsNone)
	}
	// A group set that differs from the account's cannot be repaired.
	so.cred = &syscall.Credential{Uid: 1001, Gid: 1001}
	o := run(t, proto.ModeExec, spec{argv: idArgv}, runOpts{user: "tpuser", serve: so})
	wantError(t, o, proto.KindUserNotSupported, 0, proto.EffectsNone)
}
