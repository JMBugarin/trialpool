//go:build linux

// Package serve is stage 0: it speaks TPL/1 on stdin and stdout, starts
// stage 1 with the verified identity, relays the operation's bytes under
// credit, enforces the budgets and contains everything the operation
// started.
package serve

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/JMBugarin/trialpool/launcher/internal/config"
	"github.com/JMBugarin/trialpool/launcher/internal/instance"
	"github.com/JMBugarin/trialpool/launcher/internal/proto"
	"github.com/JMBugarin/trialpool/launcher/internal/stagewire"
	"github.com/JMBugarin/trialpool/launcher/internal/sysx"
	"github.com/JMBugarin/trialpool/launcher/internal/users"
	"golang.org/x/sys/unix"
)

// Protocol budgets (section 5.6).
const (
	bindBudget   = 30 * time.Second // startup to READY
	headerBudget = 30 * time.Second // READY to HEADER
	drainBudget  = 2 * time.Second  // output after the program exits
	abortBudget  = 2 * time.Second  // idle stage 1 exiting on request
	resultBudget = 2 * time.Second  // writing RESULT
	reqBudget    = 10 * time.Second // handing the operation to stage 1
)

// Test-build settings, empty in release builds. The integration tests link
// launchers with -X .../serve.testSetupBudget=1s and one delay:
// testLookupDelay stalls the identity lookup; testSpawnDelay holds the
// session after the lookup answers, before the first check; testPrepareDelay
// holds it after stage 1's descriptors are prepared, before the last check
// and the spawn; testReadyDelay holds it after stage 1 verifies, before the
// check that precedes READY; and testReadyWriteDelay holds the writer once
// while READY is queued and not started. They show that the setup deadline
// and CANCEL still decide each setup transition (section 5.6).
var testSetupBudget, testLookupDelay, testSpawnDelay, testPrepareDelay, testReadyDelay, testReadyWriteDelay string

// testBuild reports whether any test-build setting is present.
func testBuild() bool {
	return testSetupBudget != "" || testLookupDelay != "" || testSpawnDelay != "" ||
		testPrepareDelay != "" || testReadyDelay != "" || testReadyWriteDelay != ""
}

// testHold sleeps for a test-build delay and notes it on the diagnostic
// channel. Release builds never hold.
func (s *session) testHold(setting, where string) { s.diag.testHold(setting, where) }

func (d *diag) testHold(setting, where string) {
	if t, err := time.ParseDuration(setting); err == nil && t > 0 {
		d.printf("launcher: test build: holding %s for %v", where, t)
		time.Sleep(t)
	}
}

// writerHold is the writer's test-build hold, nil in release builds.
func writerHold(d *diag) func() {
	if testReadyWriteDelay == "" {
		return nil
	}
	return func() { d.testHold(testReadyWriteDelay, "READY in the writer") }
}

// setupBudget is the startup-to-READY budget.
func setupBudget() time.Duration {
	if d, err := time.ParseDuration(testSetupBudget); err == nil && d > 0 {
		return d
	}
	return bindBudget
}

type frameEvent struct {
	f   proto.Frame
	err error
}

type recordEvent struct {
	typ     byte
	payload []byte
	err     error // io.EOF when stage 1 closed the status pipe
}

type session struct {
	cfg  config.Config
	exe  string
	w    *writer
	diag *diag

	frames chan frameEvent
	sigs   chan os.Signal

	mode byte
	op   *string
	bind proto.Bind
	hdr  proto.Header

	sup      *supervisor
	stdinW   *os.File // exec, write: stage 1's stdin
	stdoutR  *os.File
	stderrR  *os.File
	statusR  *os.File
	requestW *os.File
	master   *os.File // connect: PTY master
	records  chan recordEvent
	pumpsWG  sync.WaitGroup
	pumpsEnd chan string
	stop     chan struct{}
	q        *inQueue

	home     *string   // explicit account's HOME
	exit     *exitInfo // stage 1's exit, once seen
	stopOnce sync.Once

	granted  atomic.Int64 // DATA bytes the host may have sent in total
	received int64
	ended    bool
	output   atomic.Bool   // program output observed
	fileData atomic.Uint64 // read: bytes relayed
}

// Main runs stage 0 and returns the process exit status.
func Main() int {
	in := sysx.Pollable(0, "stdin")
	out := sysx.Pollable(1, "stdout")
	d := newDiag()
	s := &session{
		w:        newWriter(out, writerHold(d)),
		diag:     d,
		frames:   make(chan frameEvent),
		sigs:     make(chan os.Signal, 4),
		records:  make(chan recordEvent, 8),
		pumpsEnd: make(chan string, 4),
		stop:     make(chan struct{}),
		q:        newInQueue(),
	}
	signal.Notify(s.sigs, syscall.SIGTERM, syscall.SIGINT, syscall.SIGHUP, syscall.SIGPIPE)
	if err := sysx.MarkCloexec(); err != nil {
		return s.fatal("mark descriptors close-on-exec", err)
	}
	if err := unix.Prctl(unix.PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0); err != nil {
		return s.fatal("become a child subreaper", err)
	}
	exe, err := os.Executable()
	if err != nil || exe == "" || exe[0] != '/' {
		return s.fatal("locate the launcher binary", err)
	}
	s.exe = exe
	cfg, err := config.FromEnv(true)
	if err != nil {
		return s.fatal("read settings", err)
	}
	s.cfg = cfg
	inst, err := instance.Load(cfg.PodUIDFile, cfg.ContainerName, cfg.InstanceDir)
	if err != nil {
		return s.fatal("load the instance identity", err)
	}
	go s.readFrames(in)
	s.w.control(proto.FrameHello, proto.Hello(inst))
	return s.run(inst)
}

// fatal reports a launcher that cannot even send HELLO.
func (s *session) fatal(what string, err error) int {
	s.diag.printf("launcher: cannot %s: %v", what, err)
	r := s.result(proto.StatusError, proto.EffectsNone)
	r.Error = &proto.ErrorInfo{Kind: proto.KindInternal}
	return s.finish(r)
}

func (s *session) readFrames(in io.Reader) {
	r := proto.NewHostReader(in)
	for {
		f, err := r.Next()
		s.frames <- frameEvent{f, err}
		if err != nil {
			return
		}
	}
}

func (s *session) readRecords() {
	for {
		typ, p, err := stagewire.Read(s.statusR, stagewire.MaxRecord)
		s.records <- recordEvent{typ, p, err}
		if err != nil {
			return
		}
	}
}

func isCancelSignal(sig os.Signal) bool { return sig != syscall.SIGPIPE }

func (s *session) result(status, effects string) *proto.Result {
	return &proto.Result{V: proto.Version, Op: s.op, Status: status, Effects: effects}
}

func errorResult(s *session, kind, effects string) *proto.Result {
	r := s.result(proto.StatusError, effects)
	r.Error = &proto.ErrorInfo{Kind: kind}
	return r
}

func cleanupOf(o outcome) *proto.Cleanup {
	return &proto.Cleanup{Verified: o.verified, Survivors: o.survivors}
}

// noteCleanup records why containment was not verified on the diagnostic
// channel and returns the RESULT form.
func (s *session) noteCleanup(o outcome) *proto.Cleanup {
	if !o.verified {
		s.diag.printf("launcher: containment not verified: %s", o.why)
	}
	return cleanupOf(o)
}

func verifiedNone() *proto.Cleanup { return &proto.Cleanup{Verified: true, Survivors: proto.Ptr(0)} }

// finish writes RESULT and returns the exit status: 0 once it is flushed.
func (s *session) finish(r *proto.Result) int {
	if s.mode == proto.ModeProbe {
		// A probe never acts on anything, whatever ended it.
		r.Effects = proto.EffectsNone
	}
	b, err := r.Encode()
	if err != nil {
		s.diag.printf("launcher: %v", err)
		fallback := &proto.Result{V: proto.Version, Op: s.op, Status: proto.StatusError, Effects: proto.EffectsPossible,
			Error: &proto.ErrorInfo{Kind: proto.KindInternal}, Cleanup: r.Cleanup}
		if s.mode == proto.ModeProbe {
			fallback.Effects = proto.EffectsNone
		}
		if b, err = fallback.Encode(); err != nil {
			fallback.Cleanup = &proto.Cleanup{Verified: false}
			if b, err = fallback.Encode(); err != nil {
				return 1
			}
		}
	}
	err = s.w.finish(b, time.Now().Add(resultBudget))
	s.shutdown()
	if err != nil {
		s.diag.printf("launcher: RESULT not delivered: %v", err)
		return 1
	}
	return 0
}

// shutdown releases stage 1's resources after the outcome is final.
func (s *session) shutdown() {
	s.stopPumps()
	s.q.abort()
	for _, f := range []*os.File{s.stdinW, s.stdoutR, s.stderrR, s.statusR, s.requestW, s.master} {
		if f != nil {
			f.Close()
		}
	}
	if s.sup != nil {
		s.sup.stop()
	}
}

// run drives the session from HELLO to RESULT.
func (s *session) run(inst [proto.InstanceLen]byte) int {
	budget := setupBudget()
	setupDeadline := time.Now().Add(budget)
	setup := time.NewTimer(budget)
	defer setup.Stop()

	// BIND, or CANCEL instead of it.
	var bindPayload []byte
	for bindPayload == nil {
		select {
		case ev := <-s.frames:
			if ev.err != nil {
				if ev.err == io.EOF {
					return s.finishCancelled(nil)
				}
				return s.badHeader(nil)
			}
			switch ev.f.Type {
			case proto.FrameBind:
				bindPayload = ev.f.Payload
				if bindPayload == nil {
					bindPayload = []byte{}
				}
			case proto.FrameCancel:
				return s.finishCancelled(nil)
			default:
				return s.badHeader(nil)
			}
		case sig := <-s.sigs:
			if isCancelSignal(sig) {
				return s.finishCancelled(nil)
			}
		case <-setup.C:
			return s.finish(errorResult(s, proto.KindDeadline, proto.EffectsNone))
		case <-s.w.dead:
			return s.finish(errorResult(s, proto.KindInternal, proto.EffectsNone))
		}
	}
	b, err := proto.ParseBind(bindPayload)
	if err != nil {
		var be *proto.BindError
		if errors.As(err, &be) && be.Mode != 0 {
			s.setMode(be.Mode)
		}
		return s.badHeader(nil)
	}
	s.bind = b
	s.setMode(b.Mode)
	if !bytes.Equal(b.Instance[:], inst[:]) {
		return s.finish(errorResult(s, proto.KindInstanceMismatch, proto.EffectsNone))
	}

	// The lookup reads image files and can stall, so it runs aside while
	// the setup budget, CANCEL and signals stay in force. A late answer
	// finds nobody waiting: the session has already ended, without READY
	// and without stage 1.
	found := make(chan identity, 1)
	go func() { found <- s.target() }()
	var id identity
	for waiting := true; waiting; {
		select {
		case id = <-found:
			waiting = false
		case ev := <-s.frames:
			if r := s.preHeaderFrame(ev); r != nil {
				return r()
			}
		case sig := <-s.sigs:
			if isCancelSignal(sig) {
				return s.finishIdle(s.result(proto.StatusCancelled, proto.EffectsNone), true)
			}
		case <-setup.C:
			return s.finishIdle(errorResult(s, proto.KindDeadline, proto.EffectsNone), true)
		case <-s.w.dead:
			return s.finishIdle(errorResult(s, proto.KindInternal, proto.EffectsNone), true)
		}
	}
	// Termination and the deadline also come before an identity error, and
	// nothing is prepared once the budget has run out. startStage1 checks
	// again immediately before the spawn.
	s.testHold(testSpawnDelay, "before stage 1")
	if r := s.setupCheck(setupDeadline); r != nil {
		return r()
	}
	if r := s.startStage1(id, setupDeadline); r != nil {
		return r()
	}

	// Stage 1 verifies the identity; READY follows record 1.
	for verified := false; !verified; {
		select {
		case rec := <-s.records:
			switch {
			case rec.err == nil && rec.typ == stagewire.RecVerified && len(rec.payload) == 0:
				verified = true
			case rec.err == nil && rec.typ == stagewire.RecError:
				kind, _ := s.errorRecord(rec.payload)
				if kind != proto.KindUserNotSupported {
					kind = proto.KindInternal
				}
				return s.finishIdle(errorResult(s, kind, proto.EffectsNone), false)
			default:
				return s.finishIdle(errorResult(s, proto.KindInternal, proto.EffectsNone), false)
			}
		case ev := <-s.frames:
			if r := s.preHeaderFrame(ev); r != nil {
				return r()
			}
		case sig := <-s.sigs:
			if isCancelSignal(sig) {
				return s.finishIdle(s.result(proto.StatusCancelled, proto.EffectsNone), true)
			}
		case <-setup.C:
			return s.finishIdle(errorResult(s, proto.KindDeadline, proto.EffectsNone), true)
		case <-s.w.dead:
			return s.finishIdle(errorResult(s, proto.KindInternal, proto.EffectsNone), true)
		}
	}
	s.testHold(testReadyDelay, "before READY")
	if r := s.setupCheck(setupDeadline); r != nil {
		return r()
	}
	// READY is committed when the writer starts it, which it does only
	// before the setup deadline. Until then it can be withdrawn, and a
	// session that ends first never sends it (section 5.6).
	s.w.offer(proto.FrameReady, nil, setupDeadline)

	// HEADER, within its own budget from READY being queued. The setup
	// deadline still decides an unstarted READY.
	headerTimer := time.NewTimer(headerBudget)
	defer headerTimer.Stop()
	setupC := setup.C
	var hdrPayload []byte
	for hdrPayload == nil {
		select {
		case <-setupC:
			if !s.w.withdraw(proto.FrameReady) {
				setupC = nil // READY started in time
				continue
			}
			// READY was never sent: setup did not complete in time.
			// Termination requests still come first.
			if r := s.setupCheck(setupDeadline); r != nil {
				return r()
			}
			return s.finishIdle(errorResult(s, proto.KindDeadline, proto.EffectsNone), true)
		case ev := <-s.frames:
			if ev.err == nil && ev.f.Type == proto.FrameHeader {
				hdrPayload = ev.f.Payload
				if hdrPayload == nil {
					hdrPayload = []byte{}
				}
				continue
			}
			if r := s.preHeaderFrame(ev); r != nil {
				return r()
			}
		case rec := <-s.records:
			_ = rec // stage 1 ended or misbehaved while idle
			return s.finishIdle(errorResult(s, proto.KindInternal, proto.EffectsNone), true)
		case sig := <-s.sigs:
			if isCancelSignal(sig) {
				return s.finishIdle(s.result(proto.StatusCancelled, proto.EffectsNone), true)
			}
		case <-headerTimer.C:
			return s.finishIdle(errorResult(s, proto.KindDeadline, proto.EffectsNone), true)
		case <-s.w.dead:
			return s.finishIdle(errorResult(s, proto.KindInternal, proto.EffectsNone), true)
		}
	}
	received := time.Now()
	h, err := proto.ParseHeader(s.mode, hdrPayload)
	if err != nil {
		return s.badHeader(nil)
	}
	s.hdr = h
	return s.operate(received)
}

func (s *session) setMode(m byte) {
	s.mode = m
	s.op = proto.Ptr(proto.OpName(m))
}

// preHeaderFrame handles a host frame that arrives before a valid HEADER.
// It returns a finisher when the session must end.
func (s *session) preHeaderFrame(ev frameEvent) func() int {
	switch {
	case ev.err == io.EOF:
		return func() int { return s.finishIdle(s.result(proto.StatusCancelled, proto.EffectsNone), true) }
	case ev.err != nil:
		return func() int { return s.badHeader(nil) }
	case ev.f.Type == proto.FrameCancel:
		return func() int { return s.finishIdle(s.result(proto.StatusCancelled, proto.EffectsNone), true) }
	}
	return func() int { return s.badHeader(nil) }
}

// setupCheck runs at the setup transitions: after the lookup answers,
// immediately before the spawn that creates stage 1, before READY is
// queued, and when the setup deadline finds READY unstarted. When several
// select cases are ready, Go picks one at random, so the lookup answer or
// stage 1's verification can be taken while the setup deadline has passed
// or a CANCEL, signal or out-of-order frame is waiting. Those end the
// session instead, termination requests first. It returns a finisher when
// the session must end.
func (s *session) setupCheck(deadline time.Time) func() int {
	cancelled := func() int { return s.finishIdle(s.result(proto.StatusCancelled, proto.EffectsNone), true) }
	select {
	case ev := <-s.frames:
		// Before READY the host may only send CANCEL or close its side.
		return s.preHeaderFrame(ev)
	default:
	}
	for pending := true; pending; {
		select {
		case sig := <-s.sigs:
			if isCancelSignal(sig) {
				return cancelled
			}
		default:
			pending = false
		}
	}
	select {
	case <-s.w.dead:
		return func() int { return s.finishIdle(errorResult(s, proto.KindInternal, proto.EffectsNone), true) }
	default:
	}
	if !time.Now().Before(deadline) {
		return func() int { return s.finishIdle(errorResult(s, proto.KindDeadline, proto.EffectsNone), true) }
	}
	return nil
}

// badHeader reports a malformed or out-of-order BIND or HEADER.
func (s *session) badHeader(_ error) int {
	return s.finishIdle(errorResult(s, proto.KindBadHeader, proto.EffectsNone), false)
}

// finishCancelled reports a cancellation before stage 1 exists.
func (s *session) finishCancelled(_ error) int {
	r := s.result(proto.StatusCancelled, proto.EffectsNone)
	r.Cleanup = verifiedNone()
	return s.finish(r)
}

// finishIdle ends a session whose stage 1, if any, never received an
// operation. Stage 1 exits when the request pipe closes; it is contained if
// it does not. A cancellation or deadline always reports the cleanup.
func (s *session) finishIdle(r *proto.Result, reportCleanup bool) int {
	if s.sup == nil {
		if reportCleanup {
			r.Cleanup = verifiedNone()
		}
		return s.finish(r)
	}
	if s.requestW != nil {
		s.requestW.Close()
		s.requestW = nil
	}
	var o outcome
	if s.awaitExit(abortBudget) {
		o = s.sup.verifyQuiet()
		if !o.verified {
			o = s.sup.contain()
			reportCleanup = true
		}
	} else {
		o = s.sup.contain()
		reportCleanup = true
	}
	if reportCleanup || r.Status == proto.StatusCancelled {
		r.Cleanup = s.noteCleanup(o)
	}
	return s.finish(r)
}

func (s *session) errorRecord(p []byte) (string, *proto.ErrorInfo) {
	var rec stagewire.ErrorRecord
	if err := json.Unmarshal(p, &rec); err != nil {
		return proto.KindInternal, &proto.ErrorInfo{Kind: proto.KindInternal}
	}
	switch rec.Kind {
	case proto.KindUserNotSupported, proto.KindCwd, proto.KindNotFound, proto.KindNoExec,
		proto.KindExec, proto.KindFile, proto.KindIsDir, proto.KindTooLarge, proto.KindInternal:
	default:
		return proto.KindInternal, &proto.ErrorInfo{Kind: proto.KindInternal}
	}
	if rec.Errno != nil && *rec.Errno <= 0 {
		rec.Errno = nil
	}
	return rec.Kind, &proto.ErrorInfo{Kind: rec.Kind, Errno: rec.Errno, Syscall: rec.Syscall}
}

// identity is BIND USER resolved to the credentials stage 1 must have.
type identity struct {
	expect      stagewire.Creds
	cred        *syscall.Credential // nil when stage 0's credentials already match
	home        *string             // the explicit account's HOME
	unsupported bool
	err         error
}

// target resolves BIND USER. It only reads files and the process's own
// credentials, so the session can abandon it at the setup deadline.
func (s *session) target() identity {
	s.testHold(testLookupDelay, "in the identity lookup")
	cur, err := sysx.CurrentCreds()
	if err != nil {
		return identity{err: err}
	}
	if s.bind.User == nil {
		return identity{expect: cur}
	}
	pw, err := os.Open("/etc/passwd")
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return identity{unsupported: true}
		}
		return identity{err: err}
	}
	defer pw.Close()
	var gr io.Reader
	if g, err := os.Open("/etc/group"); err == nil {
		defer g.Close()
		gr = g
	} else if !errors.Is(err, os.ErrNotExist) {
		return identity{err: err}
	}
	id, err := users.Resolve(string(s.bind.User), pw, gr, s.cfg.ExtraGIDs)
	if err != nil {
		if errors.Is(err, users.ErrNoSuchUser) || errors.Is(err, users.ErrNoUIDEntry) {
			return identity{unsupported: true}
		}
		return identity{err: err}
	}
	r := identity{expect: sysx.Uniform(id.UID, id.GID, id.Groups), home: proto.Ptr(id.Home)}
	if !sysx.Equal(cur, r.expect) {
		r.cred = &syscall.Credential{Uid: id.UID, Gid: id.GID, Groups: r.expect.Groups}
	}
	return r
}

// startStage1 creates the pipes and starts stage 1 with the resolved
// identity. The last setup check runs after every descriptor is prepared,
// immediately before the spawn; a refusal closes them. Handing stage 1 the
// binding is bounded by the setup deadline. It returns a finisher when the
// session must end.
func (s *session) startStage1(id identity, setupDeadline time.Time) func() int {
	end := func(r *proto.Result) func() int { return func() int { return s.finish(r) } }
	if forceFallback != "" {
		s.diag.printf("launcher: test build: containment fallbacks forced (%s)", forceFallback)
	}
	if testBuild() {
		s.diag.printf("launcher: test build: setup budget %q, delays: lookup %q, spawn %q, prepare %q, ready %q, ready write %q",
			testSetupBudget, testLookupDelay, testSpawnDelay, testPrepareDelay, testReadyDelay, testReadyWriteDelay)
	}
	if id.unsupported {
		return end(errorResult(s, proto.KindUserNotSupported, proto.EffectsNone))
	}
	if id.err != nil {
		s.diag.printf("launcher: resolve the user: %v", id.err)
		return end(errorResult(s, proto.KindInternal, proto.EffectsNone))
	}
	expect, cred := id.expect, id.cred
	s.home = id.home

	var child []int // stage 1's descriptors 0..5
	var mine []int  // stage 0's ends
	release := func() {
		for _, fd := range child {
			unix.Close(fd)
		}
		for _, fd := range mine {
			unix.Close(fd)
		}
		child, mine = nil, nil
	}
	fail := func(what string, err error) func() int {
		release()
		s.diag.printf("launcher: %s: %v", what, err)
		return end(errorResult(s, proto.KindInternal, proto.EffectsNone))
	}
	pipe := func() (r, w int, err error) {
		r, w, err = sysx.Pipe()
		return
	}
	devnull, err := unix.Open("/dev/null", unix.O_RDWR|unix.O_CLOEXEC, 0)
	if err != nil {
		return fail("open /dev/null", err)
	}
	defer unix.Close(devnull)

	stdinR, stdinW := devnull, -1
	if s.mode == proto.ModeExec || s.mode == proto.ModeWrite {
		if stdinR, stdinW, err = pipe(); err != nil {
			return fail("create a pipe", err)
		}
		child, mine = append(child, stdinR), append(mine, stdinW)
	}
	stdoutR, stdoutW, err := pipe()
	if err != nil {
		return fail("create a pipe", err)
	}
	child, mine = append(child, stdoutW), append(mine, stdoutR)
	stderrR, stderrW, err := pipe()
	if err != nil {
		return fail("create a pipe", err)
	}
	child, mine = append(child, stderrW), append(mine, stderrR)
	statusR, statusW, err := pipe()
	if err != nil {
		return fail("create a pipe", err)
	}
	child, mine = append(child, statusW), append(mine, statusR)
	requestR, requestW, err := pipe()
	if err != nil {
		return fail("create a pipe", err)
	}
	child, mine = append(child, requestR), append(mine, requestW)

	files := []uintptr{uintptr(stdinR), uintptr(stdoutW), uintptr(stderrW), uintptr(statusW), uintptr(requestR)}
	ptyMaster := -1
	if s.mode == proto.ModeConnect {
		master, slave, err := openPTY()
		if err != nil {
			return fail("allocate a terminal", err)
		}
		child, mine = append(child, slave), append(mine, master)
		if cred != nil {
			// Let the target account reopen its terminal by name.
			_ = unix.Fchown(slave, int(cred.Uid), -1)
			_ = unix.Fchmod(slave, 0o620)
		}
		files = append(files, uintptr(slave))
		ptyMaster = master
	}
	attr := &syscall.ProcAttr{
		Dir:   "/",
		Env:   []string{},
		Files: files,
		Sys: &syscall.SysProcAttr{
			Setsid:     true,
			Pdeathsig:  syscall.SIGKILL,
			Credential: cred,
		},
	}
	// Stage 1 is created by the spawn call. Nothing but the call itself
	// separates it from this check (section 5.6).
	s.testHold(testPrepareDelay, "with stage 1's descriptors prepared")
	if r := s.setupCheck(setupDeadline); r != nil {
		release()
		return r
	}
	sup, err := spawn(s.exe, attr)
	for _, fd := range child {
		unix.Close(fd)
	}
	child = nil
	if err != nil {
		release()
		if errors.Is(err, unix.EPERM) && cred != nil {
			return end(errorResult(s, proto.KindUserNotSupported, proto.EffectsNone))
		}
		s.diag.printf("launcher: start stage 1: %v", err)
		return end(errorResult(s, proto.KindInternal, proto.EffectsNone))
	}
	s.sup = sup
	if testBuild() {
		s.diag.printf("launcher: test build: stage 1 started")
	}
	if ptyMaster >= 0 {
		s.master = sysx.Pollable(ptyMaster, "pty")
	}
	if stdinW >= 0 {
		s.stdinW = sysx.Pollable(stdinW, "stage1-stdin")
	}
	s.stdoutR = sysx.Pollable(stdoutR, "stage1-stdout")
	s.stderrR = sysx.Pollable(stderrR, "stage1-stderr")
	s.statusR = sysx.Pollable(statusR, "stage1-status")
	s.requestW = sysx.Pollable(requestW, "stage1-request")
	go s.readRecords()

	req := stagewire.BindRequest{Mode: s.mode, NoNewPrivs: s.bind.NoNewPrivs, Parent: os.Getpid(), Expect: expect}
	reqDeadline := time.Now().Add(reqBudget)
	if setupDeadline.Before(reqDeadline) {
		reqDeadline = setupDeadline
	}
	_ = s.requestW.SetWriteDeadline(reqDeadline)
	if err := stagewire.WriteJSON(s.requestW, stagewire.ReqBind, req); err != nil {
		s.diag.printf("launcher: send the binding to stage 1: %v", err)
		// Stage 1 is running; let the caller contain it.
		return nil
	}
	return nil
}

func openPTY() (master, slave int, err error) {
	master, err = unix.Open("/dev/ptmx", unix.O_RDWR|unix.O_NOCTTY|unix.O_CLOEXEC, 0)
	if err != nil {
		return -1, -1, err
	}
	if err := unix.IoctlSetPointerInt(master, unix.TIOCSPTLCK, 0); err != nil {
		unix.Close(master)
		return -1, -1, err
	}
	r, _, errno := unix.Syscall(unix.SYS_IOCTL, uintptr(master), unix.TIOCGPTPEER, uintptr(unix.O_RDWR|unix.O_NOCTTY|unix.O_CLOEXEC))
	if errno == 0 {
		return master, int(r), nil
	}
	n, err := unix.IoctlGetInt(master, unix.TIOCGPTN)
	if err != nil {
		unix.Close(master)
		return -1, -1, err
	}
	slave, err = unix.Open("/dev/pts/"+strconv.Itoa(n), unix.O_RDWR|unix.O_NOCTTY|unix.O_CLOEXEC, 0)
	if err != nil {
		unix.Close(master)
		return -1, -1, err
	}
	return master, slave, nil
}

// finalEnv builds the program's environment: the inherited one, HOME from
// passwd for an explicit account, then the caller's entries.
func finalEnv(base []string, home *string, caller [][]byte) [][]byte {
	env := make([][]byte, 0, len(base)+len(caller)+1)
	for _, kv := range base {
		env = append(env, []byte(kv))
	}
	set := func(entry []byte) {
		name := entry[:bytes.IndexByte(entry, '=')+1]
		out := env[:0]
		replaced := false
		for _, kv := range env {
			if bytes.HasPrefix(kv, name) {
				if !replaced {
					out = append(out, entry)
					replaced = true
				}
				continue
			}
			out = append(out, kv)
		}
		if !replaced {
			out = append(out, entry)
		}
		env = out
	}
	if home != nil {
		set([]byte("HOME=" + *home))
	}
	for _, kv := range caller {
		set(kv)
	}
	return env
}

// diag is the launcher's bounded diagnostic channel on stderr. It never
// carries request data or credentials.
type diag struct {
	mu   sync.Mutex
	left int
}

func newDiag() *diag { return &diag{left: 16 << 10} }

func (d *diag) printf(format string, args ...any) {
	d.mu.Lock()
	defer d.mu.Unlock()
	msg := fmt.Sprintf(format, args...) + "\n"
	if len(msg) > d.left {
		msg = msg[:d.left]
	}
	d.left -= len(msg)
	_, _ = os.Stderr.WriteString(msg)
}
