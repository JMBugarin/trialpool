//go:build linux

package itest

import (
	"bytes"
	"crypto/rand"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JMBugarin/trialpool/launcher/internal/proto"
)

func TestConnectPTY(t *testing.T) {
	o := run(t, proto.ModeConnect, spec{
		argv:    []string{"/bin/sh", "-c", "tty; stty size; test -t 0 && test -t 1 && test -t 2 && echo tty-ok"},
		winsize: &proto.WinSize{Cols: 80, Rows: 24},
	}, runOpts{})
	wantExit(t, o, 0)
	out := o.out.String()
	if !strings.Contains(out, "/dev/pts/") || !strings.Contains(out, "24 80") || !strings.Contains(out, "tty-ok") {
		t.Fatalf("output %q", out)
	}
	if o.errb.Len() != 0 {
		t.Fatalf("connect emitted ERR %q", o.errb.String())
	}
}

func TestConnectInteractive(t *testing.T) {
	h := startServe(t, serveOpts{})
	h.mustReady(proto.ModeConnect, "", false)
	h.send(proto.FrameHeader, header(spec{argv: []string{"/bin/sh"}, winsize: &proto.WinSize{Cols: 80, Rows: 24}}))
	if f := h.next(10 * time.Second); f.Type != proto.FrameStarted {
		t.Fatalf("want STARTED, got 0x%02x", f.Type)
	}
	var out strings.Builder
	waitFor := func(s string) {
		t.Helper()
		deadline := time.Now().Add(10 * time.Second)
		for !strings.Contains(out.String(), s) {
			f := h.next(time.Until(deadline))
			if f.Type != proto.FrameOut {
				t.Fatalf("want OUT, got 0x%02x (output %q)", f.Type, out.String())
			}
			out.WriteString(string(f.Payload))
		}
	}
	if err := h.sendData([]byte("stty size\n"), 64); err != nil {
		t.Fatal(err)
	}
	waitFor("24 80")
	h.send(proto.FrameResize, proto.WinSize{Cols: 132, Rows: 43}.Bytes())
	if err := h.sendData([]byte("stty size; exit 5\n"), 64); err != nil {
		t.Fatal(err)
	}
	o := h.collect(10*time.Second, nil)
	out.WriteString(o.out.String())
	wantExit(t, o, 5)
	if !strings.Contains(out.String(), "43 132") {
		t.Fatalf("output %q", out.String())
	}
}

func TestConnectHostEOFCancels(t *testing.T) {
	o := run(t, proto.ModeConnect, spec{argv: []string{"/bin/sh"}, winsize: &proto.WinSize{Cols: 80, Rows: 24}}, runOpts{
		during: func(h *host, _ uint32) { h.closeInput() },
	})
	wantStatus(t, o, proto.StatusCancelled)
	wantVerified(t, o)
}

func TestProbe(t *testing.T) {
	o := run(t, proto.ModeProbe, spec{workdir: "/tmp"}, runOpts{user: "tpuser"})
	wantStatus(t, o, proto.StatusOK)
	p := o.res.Probe
	if o.started || p == nil || p.UID != 1001 || p.GID != 1001 || !slices.Equal(p.Groups, []uint32{1001, 1500}) ||
		!p.NoNewPrivs || p.Arch != runtime.GOARCH || p.Release == "" || o.res.Effects != proto.EffectsNone {
		t.Fatalf("probe %s", describe(o.res))
	}
	o = run(t, proto.ModeProbe, spec{workdir: "/root"}, runOpts{user: "nobody"})
	wantError(t, o, proto.KindCwd, 13, proto.EffectsNone)
}

func TestProbeRejectsInput(t *testing.T) {
	h := startServe(t, serveOpts{})
	h.mustReady(proto.ModeProbe, "", false)
	h.send(proto.FrameHeader, header(spec{}))
	h.send(proto.FrameData, []byte("x"))
	r := h.result(10 * time.Second)
	// The probe may finish before the DATA is read; either way it ends.
	if r.Status != proto.StatusOK && !(r.Status == proto.StatusError && r.Error.Kind == proto.KindProtocol) {
		t.Fatalf("result %s", describe(r))
	}
}

func TestInstanceMismatch(t *testing.T) {
	h := startServe(t, serveOpts{})
	h.hello()
	var other [32]byte
	rand.Read(other[:])
	h.send(proto.FrameBind, bindPayload(proto.ModeExec, "", false, other))
	r := h.result(10 * time.Second)
	if r.Status != proto.StatusError || r.Error.Kind != proto.KindInstanceMismatch || r.Effects != proto.EffectsNone ||
		r.Op == nil || *r.Op != "exec" {
		t.Fatalf("result %s", describe(r))
	}
}

// preHeaderCase sends frames after HELLO and expects one RESULT with no
// READY before it unless ready is set.
type preHeaderCase struct {
	name  string
	ready bool // complete BIND first
	send  func(h *host)
	check func(t *testing.T, r *proto.Result)
}

func badheader(op string) func(t *testing.T, r *proto.Result) {
	return func(t *testing.T, r *proto.Result) {
		t.Helper()
		if r.Status != proto.StatusError || r.Error.Kind != proto.KindBadHeader || r.Effects != proto.EffectsNone || r.Cleanup != nil {
			t.Fatalf("result %s", describe(r))
		}
		if (op == "") != (r.Op == nil) || (r.Op != nil && *r.Op != op) {
			t.Fatalf("op in %s, want %q", describe(r), op)
		}
	}
}

func cancelled(op string) func(t *testing.T, r *proto.Result) {
	return func(t *testing.T, r *proto.Result) {
		t.Helper()
		c := r.Cleanup
		if r.Status != proto.StatusCancelled || r.Effects != proto.EffectsNone || c == nil || !c.Verified ||
			c.Survivors == nil || *c.Survivors != 0 {
			t.Fatalf("result %s", describe(r))
		}
		if (op == "") != (r.Op == nil) || (r.Op != nil && *r.Op != op) {
			t.Fatalf("op in %s, want %q", describe(r), op)
		}
	}
}

func TestPreHeaderOutcomes(t *testing.T) {
	cases := []preHeaderCase{
		{name: "header-before-bind", send: func(h *host) { h.send(proto.FrameHeader, header(spec{argv: []string{"true"}})) }, check: badheader("")},
		{name: "unknown-bind-tag", send: func(h *host) {
			h.send(proto.FrameBind, proto.NewBuilder().U8(proto.TagMode, proto.ModeExec).Raw(0x7f, nil).Bytes())
		}, check: badheader("exec")},
		{name: "bind-bad-mode", send: func(h *host) {
			h.send(proto.FrameBind, bindPayload(9, "", false, rootIns))
		}, check: badheader("")},
		{name: "bind-missing-nnp", send: func(h *host) {
			h.send(proto.FrameBind, proto.NewBuilder().U8(proto.TagMode, proto.ModeRead).Raw(proto.TagInstance, rootIns[:]).Bytes())
		}, check: badheader("read")},
		{name: "bind-oversize", send: func(h *host) { h.sendRaw(proto.Encode(proto.FrameBind, make([]byte, proto.MaxBind+1))) }, check: badheader("")},
		{name: "bind-truncated", send: func(h *host) {
			h.sendRaw(proto.Encode(proto.FrameBind, bindPayload(proto.ModeExec, "", false, rootIns))[:10])
			h.closeInput()
		}, check: badheader("")},
		{name: "cancel-before-bind", send: func(h *host) { h.send(proto.FrameCancel, nil) }, check: cancelled("")},
		{name: "eof-before-bind", send: func(h *host) { h.closeInput() }, check: cancelled("")},
		{name: "data-instead-of-header", ready: true, send: func(h *host) { h.send(proto.FrameData, []byte("x")) }, check: badheader("exec")},
		{name: "end-instead-of-header", ready: true, send: func(h *host) { h.send(proto.FrameEnd, nil) }, check: badheader("exec")},
		{name: "second-bind", ready: true, send: func(h *host) { h.send(proto.FrameBind, bindPayload(proto.ModeExec, "", false, rootIns)) }, check: badheader("exec")},
		{name: "header-missing-budget", ready: true, send: func(h *host) {
			h.send(proto.FrameHeader, proto.NewBuilder().Str(proto.TagWorkdir, "/").Str(proto.TagArgv, "true").Bytes())
		}, check: badheader("exec")},
		{name: "header-timeout-not-inside-budget", ready: true, send: func(h *host) {
			h.send(proto.FrameHeader, header(spec{argv: []string{"true"}, timeoutMS: 5000, budgetMS: 5000}))
		}, check: badheader("exec")},
		{name: "header-relative-workdir", ready: true, send: func(h *host) {
			h.send(proto.FrameHeader, header(spec{argv: []string{"true"}, workdir: "tmp"}))
		}, check: badheader("exec")},
		{name: "header-trailing-byte", ready: true, send: func(h *host) {
			h.send(proto.FrameHeader, append(header(spec{argv: []string{"true"}}), 0))
		}, check: badheader("exec")},
		{name: "header-truncated", ready: true, send: func(h *host) {
			h.sendRaw(proto.Encode(proto.FrameHeader, header(spec{argv: []string{"true"}}))[:12])
			h.closeInput()
		}, check: badheader("exec")},
		{name: "cancel-after-ready", ready: true, send: func(h *host) { h.send(proto.FrameCancel, nil) }, check: cancelled("exec")},
		{name: "eof-after-ready", ready: true, send: func(h *host) { h.closeInput() }, check: cancelled("exec")},
		{name: "unknown-frame-type", send: func(h *host) { h.sendRaw([]byte{0x7e, 0, 0, 0, 0}) }, check: badheader("")},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h := startServe(t, serveOpts{})
			if c.ready {
				h.mustReady(proto.ModeExec, "", false)
			} else {
				h.hello()
			}
			c.send(h)
			r := h.result(15 * time.Second)
			c.check(t, r)
			if bytes.Contains(h.frameLog(), []byte{proto.FrameStarted}) {
				t.Fatal("STARTED before a valid HEADER")
			}
		})
	}
}

func protocolError(t *testing.T, o *outcome) {
	t.Helper()
	wantError(t, o, proto.KindProtocol, 0, proto.EffectsPossible)
	if o.res.Cleanup == nil {
		t.Fatalf("no containment after a protocol fault: %s", describe(o.res))
	}
}

func TestPostHeaderViolations(t *testing.T) {
	cases := map[string]func(h *host, pid uint32){
		"credit-overflow": func(h *host, _ uint32) {
			big := make([]byte, proto.MaxData)
			for i := 0; i < 5; i++ {
				h.sendErr(proto.FrameData, big)
			}
		},
		"data-after-end": func(h *host, _ uint32) {
			h.send(proto.FrameEnd, nil)
			h.send(proto.FrameData, []byte("x"))
		},
		"second-end": func(h *host, _ uint32) {
			h.send(proto.FrameEnd, nil)
			h.send(proto.FrameEnd, nil)
		},
		"resize-in-exec": func(h *host, _ uint32) { h.send(proto.FrameResize, proto.WinSize{Cols: 1, Rows: 1}.Bytes()) },
		"empty-data":     func(h *host, _ uint32) { h.sendRaw([]byte{proto.FrameData, 0, 0, 0, 0}) },
		"header-again":   func(h *host, _ uint32) { h.send(proto.FrameHeader, header(spec{argv: []string{"true"}})) },
		"mid-frame-eof": func(h *host, _ uint32) {
			h.sendRaw([]byte{proto.FrameData, 0, 0, 0, 9, 'x'})
			h.closeInput()
		},
	}
	for name, during := range cases {
		t.Run(name, func(t *testing.T) {
			o := run(t, proto.ModeExec, spec{argv: []string{"sleep", "1000"}}, runOpts{noEnd: true, during: during})
			protocolError(t, o)
			wantVerified(t, o)
		})
	}
}

func TestBindDeadline(t *testing.T) {
	if testing.Short() {
		t.Skip("30 s phase budget")
	}
	h := startServe(t, serveOpts{})
	h.hello()
	start := time.Now()
	r := h.result(45 * time.Second)
	if el := time.Since(start); el < 29*time.Second || el > 40*time.Second {
		t.Fatalf("BIND budget expired after %v", el)
	}
	if r.Status != proto.StatusError || r.Effects != proto.EffectsNone {
		t.Fatalf("result %s", describe(r))
	}
}

// timedResult reads RESULT and the launcher's exit, timing each from start.
// The two are timed apart because a race-enabled launcher sleeps 1 s before
// it exits (GORACE atexit_sleep_ms).
func timedResult(h *host, start time.Time, timeout time.Duration) (r *proto.Result, answered, exited time.Duration) {
	h.t.Helper()
	f := h.next(timeout)
	answered = time.Since(start)
	if f.Type != proto.FrameResult {
		h.t.Fatalf("want RESULT, got 0x%02x %q", f.Type, f.Payload)
	}
	r = h.decode(f)
	h.expectEnd()
	return r, answered, time.Since(start)
}

// TestStalledLookupMeetsTheSetupDeadline links a launcher whose identity
// lookup takes 5 s against a 1 s setup budget. The launcher must answer at
// the deadline, or at CANCEL, without READY and without starting stage 1,
// and exit while the lookup is still running (section 5.6).
func TestStalledLookupMeetsTheSetupDeadline(t *testing.T) {
	const lookup = 5 * time.Second
	slow := buildLauncher("launcher-slow-lookup",
		"-X github.com/JMBugarin/trialpool/launcher/internal/serve.testSetupBudget=1s "+
			"-X github.com/JMBugarin/trialpool/launcher/internal/serve.testLookupDelay="+lookup.String())
	idle := func(t *testing.T, r *proto.Result, status, kind string) {
		t.Helper()
		gotKind := ""
		if r.Error != nil {
			gotKind = r.Error.Kind
		}
		if r.Status != status || gotKind != kind || r.Effects != proto.EffectsNone ||
			r.Cleanup == nil || !r.Cleanup.Verified || r.Cleanup.Survivors == nil || *r.Cleanup.Survivors != 0 {
			t.Fatalf("result %s", describe(r))
		}
	}
	for _, user := range []string{"", "tpuser"} {
		t.Run("deadline/"+map[bool]string{true: "default", false: "named"}[user == ""], func(t *testing.T) {
			h := startServe(t, serveOpts{bin: slow})
			inst := h.hello()
			start := time.Now()
			h.send(proto.FrameBind, bindPayload(proto.ModeExec, user, true, inst))
			r, answered, exited := timedResult(h, start, 2500*time.Millisecond)
			if answered > 2*time.Second {
				t.Fatalf("RESULT after %v against a 1 s setup budget", answered)
			}
			if exited >= lookup {
				t.Fatalf("exit after %v waited for the %v lookup", exited, lookup)
			}
			idle(t, r, proto.StatusError, proto.KindDeadline)
			if log := h.frameLog(); !bytes.Equal(log, []byte{proto.FrameHello, proto.FrameResult}) {
				t.Fatalf("frames %x, want HELLO then RESULT", log)
			}
		})
	}
	t.Run("cancel", func(t *testing.T) {
		h := startServe(t, serveOpts{bin: slow})
		inst := h.hello()
		h.send(proto.FrameBind, bindPayload(proto.ModeExec, "tpuser", true, inst))
		time.Sleep(300 * time.Millisecond)
		start := time.Now()
		h.send(proto.FrameCancel, nil)
		r, answered, exited := timedResult(h, start, time.Second)
		if answered > 500*time.Millisecond {
			t.Fatalf("CANCEL answered after %v", answered)
		}
		if exited >= lookup-300*time.Millisecond {
			t.Fatalf("exit after %v waited for the %v lookup", exited, lookup)
		}
		idle(t, r, proto.StatusCancelled, "")
		if log := h.frameLog(); !bytes.Equal(log, []byte{proto.FrameHello, proto.FrameResult}) {
			t.Fatalf("frames %x, want HELLO then RESULT", log)
		}
	})
}

// waitDiag waits until the launcher's diagnostics contain want.
func waitDiag(t *testing.T, h *host, want string, timeout time.Duration) {
	t.Helper()
	for end := time.Now().Add(timeout); !strings.Contains(h.stderr.String(), want); {
		if time.Now().After(end) {
			t.Fatalf("no %q within %v; stderr: %s", want, timeout, h.stderr.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestSetupTransitionsYieldToTheDeadlineAndCancel holds the session at each
// setup step until the 1 s setup budget has run out or a CANCEL is waiting:
// after the lookup answers, after stage 1's descriptors are prepared (the
// last step before the spawn), after stage 1 verifies, and in the writer
// while READY is queued and not started. Whatever select case brought the
// session there, stage 0 must end it at the transition: without starting
// stage 1 at the first two and without READY at the last two (section 5.6).
func TestSetupTransitionsYieldToTheDeadlineAndCancel(t *testing.T) {
	const budget, hold = time.Second, 1500 * time.Millisecond
	link := func(name, delay string, budget time.Duration) string {
		const pkg = "github.com/JMBugarin/trialpool/launcher/internal/serve."
		return buildLauncher(name, "-X "+pkg+"testSetupBudget="+budget.String()+" -X "+pkg+delay+"="+hold.String())
	}
	spawn := link("launcher-spawn-hold", "testSpawnDelay", budget)
	prepare := link("launcher-prepare-hold", "testPrepareDelay", budget)
	ready := link("launcher-ready-hold", "testReadyDelay", budget)
	readyWrite := link("launcher-ready-write-hold", "testReadyWriteDelay", budget)
	for _, tc := range []struct {
		name, bin, where string
		stage1           bool // whether stage 1 runs before the transition
		// cancelBin is the launcher for the CANCEL case. The session holds
		// keep the session from reading until both the deadline and CANCEL
		// are waiting. The writer hold does not, so its CANCEL case uses a
		// long budget to keep the deadline out of the race.
		cancelBin string
	}{
		{"spawn", spawn, "before stage 1", false, spawn},
		{"prepare", prepare, "with stage 1's descriptors prepared", false, prepare},
		{"ready", ready, "before READY", true, ready},
		{"ready-write", readyWrite, "READY in the writer", true,
			link("launcher-ready-write-hold-long", "testReadyWriteDelay", 20*time.Second)},
	} {
		check := func(t *testing.T, h *host, r *proto.Result, status, kind string) {
			t.Helper()
			gotKind := ""
			if r.Error != nil {
				gotKind = r.Error.Kind
			}
			if r.Status != status || gotKind != kind || r.Effects != proto.EffectsNone ||
				r.Cleanup == nil || !r.Cleanup.Verified || r.Cleanup.Survivors == nil || *r.Cleanup.Survivors != 0 {
				t.Fatalf("result %s", describe(r))
			}
			if log := h.frameLog(); !bytes.Equal(log, []byte{proto.FrameHello, proto.FrameResult}) {
				t.Fatalf("frames %x, want HELLO then RESULT", log)
			}
			diag := h.stderr.String()
			if !strings.Contains(diag, "holding "+tc.where) {
				t.Fatalf("the launcher never held %s; stderr: %s", tc.where, diag)
			}
			if started := strings.Contains(diag, "stage 1 started"); started != tc.stage1 {
				t.Fatalf("stage 1 started: %v, want %v; stderr: %s", started, tc.stage1, diag)
			}
		}
		for _, v := range []struct {
			name string
			mode byte
			user string
		}{
			{"default", proto.ModeExec, ""},
			{"named", proto.ModeExec, "tpuser"},
			{"connect", proto.ModeConnect, "tpuser"}, // also prepares a terminal
		} {
			t.Run(tc.name+"/deadline/"+v.name, func(t *testing.T) {
				h := startServe(t, serveOpts{bin: tc.bin})
				inst := h.hello()
				start := time.Now()
				h.send(proto.FrameBind, bindPayload(v.mode, v.user, true, inst))
				r, answered, _ := timedResult(h, start, hold+3*time.Second)
				if answered < hold {
					t.Fatalf("RESULT after %v, before the %v hold ended", answered, hold)
				}
				check(t, h, r, proto.StatusError, proto.KindDeadline)
			})
		}
		t.Run(tc.name+"/cancel", func(t *testing.T) {
			h := startServe(t, serveOpts{bin: tc.cancelBin})
			inst := h.hello()
			start := time.Now()
			h.send(proto.FrameBind, bindPayload(proto.ModeExec, "tpuser", true, inst))
			waitDiag(t, h, "holding "+tc.where, budget)
			h.send(proto.FrameCancel, nil)
			r, answered, _ := timedResult(h, start, hold+3*time.Second)
			if answered < hold {
				t.Fatalf("RESULT after %v, before the %v hold ended", answered, hold)
			}
			// Termination wins over the deadline and over READY.
			check(t, h, r, proto.StatusCancelled, "")
		})
	}
}
