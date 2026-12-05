//go:build linux

// Package itest drives the built launcher end to end as a TPL/1 host. It
// needs Linux, root and TRIALPOOL_LAUNCHER_ITEST=1, and is meant for a
// throwaway container (see dev/launcher-itest.sh).
package itest

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/JMBugarin/trialpool/launcher/internal/instance"
	"github.com/JMBugarin/trialpool/launcher/internal/proto"
	"github.com/JMBugarin/trialpool/launcher/internal/sysx"
)

const podUID = "0d1f5a3c-1111-4222-8333-944455556666"

var (
	bin string // the built launcher
	// binFallback forces the containment paths for kernels without pidfds
	// or /proc children files.
	binFallback string
	workDir     string // scratch space shared by the tests (mode 0755)
	uidFile     string
	rootEnv     []string // serve environment for the root instance
	rootIns     [32]byte
)

func TestMain(m *testing.M) {
	if os.Getenv("TRIALPOOL_LAUNCHER_ITEST") != "1" || os.Geteuid() != 0 {
		fmt.Println("skipping launcher integration tests: set TRIALPOOL_LAUNCHER_ITEST=1 and run as root on Linux")
		os.Exit(0)
	}
	syscall.Umask(0o022)
	var err error
	workDir, err = os.MkdirTemp("", "tp-itest-")
	must(err)
	must(os.Chmod(workDir, 0o755))
	bin = buildLauncher("launcher", "")
	binFallback = buildLauncher("launcher-fallback",
		"-X github.com/JMBugarin/trialpool/launcher/internal/serve.forceFallback=pidfd,children")
	uidFile = filepath.Join(workDir, "uid")
	must(os.WriteFile(uidFile, []byte(podUID), 0o444))
	ensureUsers()
	rootEnv, rootIns = newInstance(0, 0)
	code := m.Run()
	os.RemoveAll(workDir)
	os.Exit(code)
}

func buildLauncher(name, ldflags string) string {
	out := filepath.Join(workDir, name)
	args := []string{"build", "-o", out}
	env := append(os.Environ(), "CGO_ENABLED=0")
	if os.Getenv("TRIALPOOL_ITEST_RACE") == "1" {
		args = append(args, "-race")
		env = append(os.Environ(), "CGO_ENABLED=1")
	}
	if ldflags != "" {
		args = append(args, "-ldflags", ldflags)
	}
	build := exec.Command("go", append(args, "../../cmd/launcher")...)
	build.Env = env
	build.Stdout, build.Stderr = os.Stderr, os.Stderr
	must(build.Run())
	must(os.Chmod(out, 0o555))
	return out
}

// eachBuild runs f against the normal launcher and the fallback build.
func eachBuild(t *testing.T, f func(t *testing.T, so serveOpts)) {
	t.Run("pidfd", func(t *testing.T) { f(t, serveOpts{}) })
	t.Run("fallback", func(t *testing.T) { f(t, serveOpts{bin: binFallback}) })
}

func must(err error) {
	if err != nil {
		panic(err)
	}
}

// newInstance writes a fresh nonce owned by uid:gid and returns the serve
// environment that points at it, with the instance bytes serve will report.
func newInstance(uid, gid int) ([]string, [32]byte) {
	dir, err := os.MkdirTemp(workDir, "instance-")
	must(err)
	nonce := make([]byte, 32)
	_, err = rand.Read(nonce)
	must(err)
	must(os.WriteFile(filepath.Join(dir, "nonce"), nonce, 0o400))
	must(os.Chown(filepath.Join(dir, "nonce"), uid, gid))
	must(os.Chmod(dir, 0o700))
	must(os.Chown(dir, uid, gid))
	env := []string{
		"PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
		"HOME=/root",
		"TRIALPOOL_CONTAINER_NAME=task",
		"TRIALPOOL_POD_UID_FILE=" + uidFile,
		"TRIALPOOL_INSTANCE_DIR=" + dir,
	}
	return env, instance.Compute(podUID, "task", nonce)
}

// ensureUsers creates tpuser (1001, primary group 1001, member of tpextra
// 1500) when missing.
func ensureUsers() {
	run := func(args ...string) {
		c := exec.Command(args[0], args[1:]...)
		c.Stdout, c.Stderr = io.Discard, io.Discard
		_ = c.Run()
	}
	run("groupadd", "-g", "1001", "tpuser")
	run("groupadd", "-g", "1500", "tpextra")
	run("useradd", "-u", "1001", "-g", "1001", "-G", "tpextra", "-m", "-d", "/home/tpuser", "-s", "/bin/sh", "tpuser")
}

type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

type frameOrErr struct {
	f   proto.Frame
	err error
}

// host is one TPL/1 session with a launcher serve process. A reader goroutine
// accounts CREDIT itself and queues every other frame without bound, so a
// test can send DATA from another goroutine while draining output.
type host struct {
	t      *testing.T
	cmd    *exec.Cmd
	in     io.WriteCloser
	inMu   sync.Mutex
	stderr lockedBuffer
	ins    [32]byte

	mu      sync.Mutex
	cond    *sync.Cond
	queue   []frameOrErr
	notify  chan struct{}
	credit  int64
	closed  bool
	log     []byte // every frame type in arrival order, CREDIT included
	exited  chan struct{}
	waitErr error
}

type serveOpts struct {
	bin  string   // launcher to run; default bin
	env  []string // replaces the root instance environment
	ins  *[32]byte
	cred *syscall.Credential
}

func startServe(t *testing.T, o serveOpts) *host {
	t.Helper()
	h := &host{t: t, notify: make(chan struct{}, 1), exited: make(chan struct{}), ins: rootIns}
	h.cond = sync.NewCond(&h.mu)
	path := bin
	if o.bin != "" {
		path = o.bin
	}
	h.cmd = exec.Command(path, "serve")
	h.cmd.Env = rootEnv
	if o.env != nil {
		h.cmd.Env = o.env
	}
	if o.ins != nil {
		h.ins = *o.ins
	}
	h.cmd.Dir = "/"
	if o.cred != nil {
		h.cmd.SysProcAttr = &syscall.SysProcAttr{Credential: o.cred}
	}
	in, err := h.cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	out, err := h.cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	h.in = in
	h.cmd.Stderr = &h.stderr
	if err := h.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	go func() {
		r := proto.NewLauncherReader(out)
		for {
			f, err := r.Next()
			h.mu.Lock()
			if err == nil {
				h.log = append(h.log, f.Type)
			}
			if err == nil && f.Type == proto.FrameCredit {
				h.credit += int64(binary.BigEndian.Uint32(f.Payload))
			} else {
				h.queue = append(h.queue, frameOrErr{f, err})
			}
			if err != nil {
				h.closed = true
			}
			h.cond.Broadcast()
			h.mu.Unlock()
			select {
			case h.notify <- struct{}{}:
			default:
			}
			if err != nil {
				h.waitErr = h.cmd.Wait()
				close(h.exited)
				return
			}
		}
	}()
	t.Cleanup(func() {
		h.closeInput()
		select {
		case <-h.exited:
		case <-time.After(30 * time.Second):
			h.cmd.Process.Kill()
			t.Errorf("launcher did not exit; stderr: %s", h.stderr.String())
		}
	})
	return h
}

// next returns the next non-CREDIT frame.
func (h *host) next(timeout time.Duration) proto.Frame {
	h.t.Helper()
	f, err := h.nextErr(timeout)
	if err != nil {
		h.t.Fatalf("read frame: %v (stderr: %s)", err, h.stderr.String())
	}
	return f
}

func (h *host) nextErr(timeout time.Duration) (proto.Frame, error) {
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	for {
		h.mu.Lock()
		if len(h.queue) > 0 {
			fe := h.queue[0]
			h.queue = h.queue[1:]
			h.mu.Unlock()
			return fe.f, fe.err
		}
		h.mu.Unlock()
		select {
		case <-h.notify:
		case <-deadline.C:
			return proto.Frame{}, fmt.Errorf("no frame within %v", timeout)
		}
	}
}

func (h *host) frameLog() []byte {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]byte(nil), h.log...)
}

func (h *host) sendErr(typ byte, payload []byte) error {
	h.inMu.Lock()
	defer h.inMu.Unlock()
	_, err := h.in.Write(proto.Encode(typ, payload))
	return err
}

func (h *host) send(typ byte, payload []byte) {
	h.t.Helper()
	if err := h.sendErr(typ, payload); err != nil {
		h.t.Fatalf("send 0x%02x: %v", typ, err)
	}
}

// sendRaw writes bytes that need not form a frame.
func (h *host) sendRaw(b []byte) {
	h.t.Helper()
	h.inMu.Lock()
	defer h.inMu.Unlock()
	if _, err := h.in.Write(b); err != nil {
		h.t.Fatalf("send raw: %v", err)
	}
}

func (h *host) closeInput() {
	h.inMu.Lock()
	defer h.inMu.Unlock()
	h.in.Close()
}

// sendData sends b as DATA frames of at most chunk bytes, waiting for credit
// as a host must. It can run on its own goroutine.
func (h *host) sendData(b []byte, chunk int) error {
	for len(b) > 0 {
		n := min(len(b), chunk)
		h.mu.Lock()
		for h.credit < int64(n) && !h.closed {
			h.cond.Wait()
		}
		if h.credit < int64(n) {
			h.mu.Unlock()
			return errors.New("launcher output ended while waiting for credit")
		}
		h.credit -= int64(n)
		h.mu.Unlock()
		if err := h.sendErr(proto.FrameData, b[:n]); err != nil {
			return err
		}
		b = b[n:]
	}
	return nil
}

func (h *host) hello() [32]byte {
	h.t.Helper()
	f := h.next(10 * time.Second)
	if f.Type != proto.FrameHello {
		h.t.Fatalf("first frame 0x%02x, want HELLO: %q", f.Type, f.Payload)
	}
	inst, err := proto.ParseHello(f.Payload)
	if err != nil {
		h.t.Fatal(err)
	}
	if inst != h.ins {
		h.t.Fatalf("HELLO instance %x, want %x", inst, h.ins)
	}
	return inst
}

func bindPayload(mode byte, user string, nnp bool, inst [32]byte) []byte {
	b := proto.NewBuilder().U8(proto.TagMode, mode).Raw(proto.TagInstance, inst[:])
	if user != "" {
		b.Str(proto.TagUser, user)
	}
	v := byte(0)
	if nnp {
		v = 1
	}
	return b.U8(proto.TagNoNewPrivs, v).Bytes()
}

// handshake reads HELLO, sends BIND and waits for READY. It returns nil on
// READY, or the RESULT that ended the session.
func (h *host) handshake(mode byte, user string, nnp bool) *proto.Result {
	h.t.Helper()
	inst := h.hello()
	h.send(proto.FrameBind, bindPayload(mode, user, nnp, inst))
	f := h.next(15 * time.Second)
	switch f.Type {
	case proto.FrameReady:
		return nil
	case proto.FrameResult:
		r := h.decode(f)
		h.expectEnd()
		return r
	}
	h.t.Fatalf("after BIND got 0x%02x", f.Type)
	return nil
}

func (h *host) mustReady(mode byte, user string, nnp bool) {
	h.t.Helper()
	if r := h.handshake(mode, user, nnp); r != nil {
		h.t.Fatalf("BIND failed: %s", describe(r))
	}
}

func (h *host) decode(f proto.Frame) *proto.Result {
	h.t.Helper()
	r, err := proto.DecodeResult(f.Payload)
	if err != nil {
		h.t.Fatalf("bad RESULT %s: %v", f.Payload, err)
	}
	return r
}

// result reads the next frame, which must be RESULT, and checks the end.
func (h *host) result(timeout time.Duration) *proto.Result {
	h.t.Helper()
	f := h.next(timeout)
	if f.Type != proto.FrameResult {
		h.t.Fatalf("want RESULT, got 0x%02x %q", f.Type, f.Payload)
	}
	r := h.decode(f)
	h.expectEnd()
	return r
}

// expectEnd checks that RESULT was the last frame and the launcher exited 0.
func (h *host) expectEnd() {
	h.t.Helper()
	f, err := h.nextErr(5 * time.Second)
	if err != io.EOF {
		h.t.Fatalf("after RESULT: frame 0x%02x, err %v", f.Type, err)
	}
	select {
	case <-h.exited:
		if h.waitErr != nil {
			h.t.Fatalf("launcher exit: %v (stderr: %s)", h.waitErr, h.stderr.String())
		}
	case <-time.After(10 * time.Second):
		h.t.Fatal("launcher did not exit after RESULT")
	}
}

type outcome struct {
	res     *proto.Result
	started bool
	pid     uint32
	out     bytes.Buffer
	errb    bytes.Buffer
	data    bytes.Buffer
	elapsed time.Duration
	sendErr error
	stderr  string // the launcher's diagnostics
}

// collect reads frames until RESULT. onStarted runs once STARTED arrives.
func (h *host) collect(timeout time.Duration, onStarted func(pid uint32)) *outcome {
	h.t.Helper()
	o := &outcome{}
	start := time.Now()
	deadline := start.Add(timeout)
	for {
		f := h.next(time.Until(deadline))
		switch f.Type {
		case proto.FrameStarted:
			if o.started {
				h.t.Fatal("second STARTED")
			}
			o.started = true
			o.pid = binary.BigEndian.Uint32(f.Payload)
			if onStarted != nil {
				onStarted(o.pid)
			}
		case proto.FrameOut:
			o.out.Write(f.Payload)
		case proto.FrameErr:
			o.errb.Write(f.Payload)
		case proto.FrameFileData:
			o.data.Write(f.Payload)
		case proto.FrameResult:
			o.elapsed = time.Since(start)
			o.res = h.decode(f)
			h.expectEnd()
			o.stderr = h.stderr.String()
			h.checkOrder()
			return o
		default:
			h.t.Fatalf("unexpected frame 0x%02x", f.Type)
		}
	}
}

// checkOrder verifies that output and credit never precede STARTED and that
// RESULT is last.
func (h *host) checkOrder() {
	h.t.Helper()
	log := h.frameLog()
	started := bytes.IndexByte(log, proto.FrameStarted)
	for i, typ := range log {
		switch typ {
		case proto.FrameOut, proto.FrameErr, proto.FrameFileData, proto.FrameCredit:
			if started < 0 || i < started {
				h.t.Fatalf("frame 0x%02x before STARTED: % x", typ, log)
			}
		}
	}
	if log[len(log)-1] != proto.FrameResult {
		h.t.Fatalf("RESULT is not last: % x", log)
	}
}

func describe(r *proto.Result) string {
	b, err := r.Encode()
	if err != nil {
		return fmt.Sprintf("%+v (invalid: %v)", *r, err)
	}
	return string(b)
}

type spec struct {
	argv      []string
	env       []string
	workdir   string
	cwd       *string
	timeoutMS uint64
	budgetMS  uint64
	path      string
	limit     *uint64
	winsize   *proto.WinSize
}

func header(s spec) []byte {
	wd := s.workdir
	if wd == "" {
		wd = "/"
	}
	budget := s.budgetMS
	if budget == 0 {
		budget = 120_000
	}
	b := proto.NewBuilder().Str(proto.TagWorkdir, wd).U64(proto.TagBudgetMS, budget)
	for _, a := range s.argv {
		b.Str(proto.TagArgv, a)
	}
	for _, e := range s.env {
		b.Str(proto.TagEnv, e)
	}
	if s.cwd != nil {
		b.Str(proto.TagCwd, *s.cwd)
	}
	if s.timeoutMS > 0 {
		b.U64(proto.TagTimeoutMS, s.timeoutMS)
	}
	if s.path != "" {
		b.Str(proto.TagPath, s.path)
	}
	if s.limit != nil {
		b.U64(proto.TagLimit, *s.limit)
	}
	if s.winsize != nil {
		b.Raw(proto.TagWinSize, s.winsize.Bytes())
	}
	return b.Bytes()
}

type runOpts struct {
	serve serveOpts
	user  string
	nnp   *bool
	stdin []byte // sent after STARTED, then END (exec/write)
	noEnd bool
	// during runs after STARTED on the test goroutine, before input is sent.
	during func(h *host, pid uint32)
}

// run performs one complete operation and returns its outcome. A BIND
// failure returns that RESULT with started false.
func run(t *testing.T, mode byte, s spec, o runOpts) *outcome {
	t.Helper()
	h := startServe(t, o.serve)
	nnp := o.user != "" && o.user != "root" && o.user != "0"
	if o.nnp != nil {
		nnp = *o.nnp
	}
	if r := h.handshake(mode, o.user, nnp); r != nil {
		return &outcome{res: r}
	}
	h.send(proto.FrameHeader, header(s))
	var sendErr error
	var wg sync.WaitGroup
	oc := h.collect(90*time.Second, func(pid uint32) {
		if o.during != nil {
			o.during(h, pid)
		}
		if mode == proto.ModeExec || mode == proto.ModeWrite {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if o.stdin != nil {
					if sendErr = h.sendData(o.stdin, proto.MaxData); sendErr != nil {
						return
					}
				}
				if !o.noEnd {
					sendErr = h.sendErr(proto.FrameEnd, nil)
				}
			}()
		}
	})
	wg.Wait()
	oc.sendErr = sendErr
	return oc
}

func wantStatus(t *testing.T, o *outcome, status string) {
	t.Helper()
	if o.res == nil {
		t.Fatal("no RESULT")
	}
	if o.res.Status != status {
		t.Fatalf("status %q, want %q: %s\nstdout: %q\nstderr: %q", o.res.Status, status, describe(o.res), o.out.String(), o.errb.String())
	}
}

func wantExit(t *testing.T, o *outcome, code int) {
	t.Helper()
	wantStatus(t, o, proto.StatusExited)
	if *o.res.ExitCode != code {
		t.Fatalf("exit %d, want %d: stdout %q stderr %q", *o.res.ExitCode, code, o.out.String(), o.errb.String())
	}
	if o.res.Effects != proto.EffectsPossible {
		t.Fatalf("effects %q after a command ran", o.res.Effects)
	}
}

func wantError(t *testing.T, o *outcome, kind string, errno int, effects string) {
	t.Helper()
	wantStatus(t, o, proto.StatusError)
	if o.res.Error.Kind != kind {
		t.Fatalf("error kind %q, want %q: %s", o.res.Error.Kind, kind, describe(o.res))
	}
	if errno != 0 && (o.res.Error.Errno == nil || *o.res.Error.Errno != errno) {
		t.Fatalf("errno %v, want %d: %s", o.res.Error.Errno, errno, describe(o.res))
	}
	if effects != "" && o.res.Effects != effects {
		t.Fatalf("effects %q, want %q: %s", o.res.Effects, effects, describe(o.res))
	}
}

func wantVerified(t *testing.T, o *outcome) {
	t.Helper()
	c := o.res.Cleanup
	if c == nil || !c.Verified || c.Survivors == nil || *c.Survivors != 0 {
		t.Fatalf("cleanup not verified: %s\nlauncher: %s", describe(o.res), o.stderr)
	}
}

// liveWithMarker counts live processes whose command line contains marker,
// counting a zombie leader whose other threads still run as live.
func liveWithMarker(marker string) int {
	n := 0
	all, err := sysx.Scan()
	if err != nil {
		panic(err)
	}
	for pid, p := range all {
		cmd, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/cmdline")
		if err == nil && bytes.Contains(cmd, []byte(marker)) && p.Live() {
			n++
		}
	}
	return n
}

func ptr[T any](v T) *T { return &v }
