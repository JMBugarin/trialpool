//go:build linux

package serve

import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"time"

	"github.com/JMBugarin/trialpool/launcher/internal/proto"
	"github.com/JMBugarin/trialpool/launcher/internal/stagewire"
	"golang.org/x/sys/unix"
)

func ms(n uint64) time.Duration { return time.Duration(n) * time.Millisecond }

func (s *session) noteExit(ex exitInfo) { s.exit = &ex }

// awaitExit waits up to d for stage 1's exit.
func (s *session) awaitExit(d time.Duration) bool {
	if s.exit != nil {
		return true
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case ex := <-s.sup.exited:
		s.noteExit(ex)
		return true
	case <-t.C:
		return false
	}
}

func (s *session) stopPumps() {
	s.stopOnce.Do(func() {
		close(s.stop)
		// Closing the read ends interrupts pumps blocked in Read.
		for _, f := range []*os.File{s.stdoutR, s.stderrR, s.master} {
			if f != nil {
				_ = f.SetReadDeadline(time.Now())
			}
		}
	})
	waited := make(chan struct{})
	go func() { s.pumpsWG.Wait(); close(waited) }()
	select {
	case <-waited:
	case <-time.After(time.Second):
	}
}

// pumpOutput relays one output stream as typ frames until EOF or stop.
func (s *session) pumpOutput(f *os.File, typ byte, name string) {
	defer func() { s.pumpsEnd <- name }()
	defer s.pumpsWG.Done()
	buf := make([]byte, 64<<10)
	for {
		n, err := f.Read(buf)
		if n > 0 {
			s.output.Store(true)
			if typ == proto.FrameFileData && s.fileData.Add(uint64(n)) > s.hdr.Limit {
				return // stage 1 exceeded LIMIT; its error record follows
			}
			if s.w.output(typ, bytes.Clone(buf[:n]), s.stop) != nil {
				return
			}
		}
		if err != nil {
			return
		}
	}
}

// pumpDiag copies a stream nothing should write to into the diagnostics.
func (s *session) pumpDiag(f *os.File, name string) {
	buf := make([]byte, 4<<10)
	for {
		n, err := f.Read(buf)
		if n > 0 {
			s.diag.printf("launcher: stage 1 %s: %q", name, buf[:n])
		}
		if err != nil {
			return
		}
	}
}

// containAndFinish terminates and verifies everything the operation started
// and reports r with the cleanup outcome.
func (s *session) containAndFinish(r *proto.Result) int {
	s.q.abort()
	o := s.sup.contain()
	s.stopPumps()
	r.Cleanup = s.noteCleanup(o)
	return s.finish(r)
}

func (s *session) budgetResult() *proto.Result {
	if s.mode == proto.ModeRead || s.mode == proto.ModeWrite {
		return s.result(proto.StatusTimeout, proto.EffectsPossible) // the file deadline
	}
	return errorResult(s, proto.KindDeadline, proto.EffectsPossible)
}

// operate runs a validated HEADER to its RESULT.
func (s *session) operate(received time.Time) int {
	budget := time.NewTimer(time.Until(received.Add(ms(s.hdr.BudgetMS))))
	defer budget.Stop()
	var command <-chan time.Time
	if s.mode == proto.ModeExec && s.hdr.TimeoutMS > 0 {
		t := time.NewTimer(time.Until(received.Add(ms(s.hdr.TimeoutMS))))
		defer t.Stop()
		command = t.C
	}

	op := stagewire.OpRequest{Workdir: s.hdr.Workdir, Limit: s.hdr.Limit}
	switch s.mode {
	case proto.ModeExec, proto.ModeConnect:
		op.Cwd, op.HasCwd = s.hdr.Cwd, s.hdr.Cwd != nil
		op.Argv = s.hdr.Argv
		op.Env = finalEnv(os.Environ(), s.home, s.hdr.Env)
	case proto.ModeRead, proto.ModeWrite:
		op.Path = s.hdr.Path
	}
	if s.mode == proto.ModeConnect {
		if err := setWinSize(s.master, s.hdr.WinSize); err != nil {
			s.diag.printf("launcher: set the window size: %v", err)
		}
	}
	reqW := s.requestW
	go func() {
		_ = reqW.SetWriteDeadline(time.Now().Add(reqBudget))
		if err := stagewire.WriteJSON(reqW, stagewire.ReqOp, op); err != nil {
			s.diag.printf("launcher: hand the operation to stage 1: %v", err)
		}
		reqW.Close()
	}()

	// Until STARTED only CANCEL may arrive from the host.
	isExec := s.mode == proto.ModeExec || s.mode == proto.ModeConnect
	attempted, statusEOF := false, false
	for started := false; !started; {
		select {
		case rec := <-s.records:
			switch {
			case rec.err == io.EOF:
				statusEOF = true
				if isExec && attempted {
					started = true // the exec boundary may have been crossed
					continue
				}
				// Stage 1 ended without a record. Nothing ran yet for exec or
				// a probe, but a file worker may have opened its file, and
				// opening a FIFO or device can act on it.
				effects := proto.EffectsNone
				if s.mode == proto.ModeRead || s.mode == proto.ModeWrite {
					effects = proto.EffectsPossible
				}
				return s.finishIdle(errorResult(s, proto.KindInternal, effects), false)
			case rec.err != nil:
				return s.containAndFinish(errorResult(s, proto.KindInternal, proto.EffectsPossible))
			case rec.typ == stagewire.RecExecAttempt && isExec && len(rec.payload) == 0:
				attempted = true
			case rec.typ == stagewire.RecOpened && !isExec && s.mode != proto.ModeProbe && len(rec.payload) == 0:
				started = true
			case rec.typ == stagewire.RecError:
				_, info := s.errorRecord(rec.payload)
				effects := proto.EffectsNone
				if s.mode == proto.ModeWrite {
					effects = proto.EffectsPossible // parents may have been created
				}
				r := s.result(proto.StatusError, effects)
				r.Error = info
				return s.finishIdle(r, false)
			case rec.typ == stagewire.RecDone && s.mode == proto.ModeProbe:
				var p proto.Probe
				dec := json.NewDecoder(bytes.NewReader(rec.payload))
				dec.DisallowUnknownFields()
				if dec.Decode(&p) != nil {
					return s.finishIdle(errorResult(s, proto.KindInternal, proto.EffectsNone), false)
				}
				r := s.result(proto.StatusOK, proto.EffectsNone)
				r.Probe = &p
				return s.finishIdle(r, false)
			default:
				return s.containAndFinish(errorResult(s, proto.KindInternal, proto.EffectsPossible))
			}
		case ex := <-s.sup.exited:
			s.noteExit(ex) // the status pipe's EOF decides
		case ev := <-s.frames:
			if ev.err == io.EOF || (ev.err == nil && ev.f.Type == proto.FrameCancel) {
				return s.containAndFinish(s.result(proto.StatusCancelled, proto.EffectsPossible))
			}
			return s.containAndFinish(errorResult(s, proto.KindProtocol, proto.EffectsPossible))
		case sig := <-s.sigs:
			if isCancelSignal(sig) {
				return s.containAndFinish(s.result(proto.StatusCancelled, proto.EffectsPossible))
			}
		case <-budget.C:
			return s.containAndFinish(s.budgetResult())
		case <-command:
			return s.containAndFinish(s.result(proto.StatusTimeout, proto.EffectsPossible))
		case <-s.w.dead:
			return s.containAndFinish(errorResult(s, proto.KindInternal, proto.EffectsPossible))
		}
	}

	// STARTED, initial credit, and the byte pumps.
	s.w.control(proto.FrameStarted, proto.U32(uint32(s.sup.leader)))
	takesInput := s.mode == proto.ModeExec || s.mode == proto.ModeWrite || s.mode == proto.ModeConnect
	if takesInput {
		s.granted.Store(proto.InitialCredit)
		s.w.grant(proto.InitialCredit)
		grant := func(n int) {
			s.granted.Add(int64(n))
			s.w.grant(n)
		}
		switch s.mode {
		case proto.ModeConnect:
			go pumpInput(s.q, s.master, false, grant)
		default:
			go pumpInput(s.q, s.stdinW, true, grant)
		}
	}
	required := 0
	switch s.mode {
	case proto.ModeExec:
		s.pumpsWG.Add(2)
		go s.pumpOutput(s.stdoutR, proto.FrameOut, "stdout")
		go s.pumpOutput(s.stderrR, proto.FrameErr, "stderr")
		required = 2
	case proto.ModeConnect:
		s.pumpsWG.Add(1)
		go s.pumpOutput(s.master, proto.FrameOut, "pty")
		go s.pumpDiag(s.stdoutR, "stdout")
		go s.pumpDiag(s.stderrR, "stderr")
		required = 1
	case proto.ModeRead:
		s.pumpsWG.Add(1)
		go s.pumpOutput(s.stdoutR, proto.FrameFileData, "data")
		go s.pumpDiag(s.stderrR, "stderr")
		required = 1
	case proto.ModeWrite:
		go s.pumpDiag(s.stdoutR, "stdout")
		go s.pumpDiag(s.stderrR, "stderr")
	}

	pumpsDone := 0
	done := false
	var fileErr *proto.ErrorInfo
	var drainC <-chan time.Time
	drainStarted, drained := false, false
	for {
		// Completion.
		if isExec && s.exit != nil && (pumpsDone == required || drained) {
			break
		}
		if !isExec && s.exit != nil && statusEOF && pumpsDone == required && (done || fileErr != nil) {
			break
		}
		if !isExec && s.exit != nil && statusEOF && !done && fileErr == nil {
			// The file worker ended without its final record: the operation
			// did not finish, and that is the launcher's failure, never the
			// file deadline.
			s.diag.printf("launcher: the file worker ended without a result (%s)", s.exit)
			return s.containAndFinish(errorResult(s, proto.KindInternal, proto.EffectsPossible))
		}
		if isExec && s.exit != nil && !drainStarted {
			drainStarted = true
			t := time.NewTimer(drainBudget)
			defer t.Stop()
			drainC = t.C
		}

		select {
		case ev := <-s.frames:
			if r := s.hostFrame(ev); r != nil {
				return s.containAndFinish(r)
			}
		case rec := <-s.records:
			switch {
			case rec.err == io.EOF:
				statusEOF = true
			case rec.err != nil:
				return s.containAndFinish(errorResult(s, proto.KindInternal, proto.EffectsPossible))
			case !isExec && !statusEOF && rec.typ == stagewire.RecDone && len(rec.payload) == 0 && !done && fileErr == nil:
				done = true
			case !isExec && !statusEOF && rec.typ == stagewire.RecError && !done && fileErr == nil:
				_, fileErr = s.errorRecord(rec.payload)
			default:
				return s.containAndFinish(errorResult(s, proto.KindInternal, proto.EffectsPossible))
			}
		case ex := <-s.sup.exited:
			s.noteExit(ex)
		case <-s.pumpsEnd:
			pumpsDone++
		case sig := <-s.sigs:
			if isCancelSignal(sig) {
				return s.containAndFinish(s.result(proto.StatusCancelled, proto.EffectsPossible))
			}
		case <-budget.C:
			if isExec && s.exit != nil {
				drained = true // the program finished in time; stop draining
				continue
			}
			return s.containAndFinish(s.budgetResult())
		case <-command:
			if s.exit != nil {
				continue // the program finished before its deadline
			}
			return s.containAndFinish(s.result(proto.StatusTimeout, proto.EffectsPossible))
		case <-drainC:
			drained = true
		case <-s.w.dead:
			return s.containAndFinish(errorResult(s, proto.KindInternal, proto.EffectsPossible))
		}
	}

	s.stopPumps()
	if !isExec {
		if fileErr != nil {
			r := s.result(proto.StatusError, proto.EffectsPossible)
			r.Error = fileErr
			return s.finish(r)
		}
		if s.mode == proto.ModeWrite && !s.ended {
			return s.containAndFinish(errorResult(s, proto.KindInternal, proto.EffectsPossible))
		}
		return s.finish(s.result(proto.StatusOK, proto.EffectsPossible))
	}
	ex := *s.exit
	if !ex.signaled {
		r := s.result(proto.StatusExited, proto.EffectsPossible)
		r.ExitCode = proto.Ptr(ex.code)
		return s.finish(r)
	}
	if s.output.Load() || ex.committed {
		r := s.result(proto.StatusSignaled, proto.EffectsPossible)
		r.Signal = proto.Ptr(ex.code)
		return s.finish(r)
	}
	// Stage 1 died by a signal with no evidence that execve committed.
	return s.containAndFinish(errorResult(s, proto.KindLaunchUnknown, proto.EffectsPossible))
}

// setWinSize applies a terminal size without switching f to blocking mode,
// which f.Fd() would do.
func setWinSize(f *os.File, w proto.WinSize) error {
	rc, err := f.SyscallConn()
	if err != nil {
		return err
	}
	var ioErr error
	if err := rc.Control(func(fd uintptr) {
		ioErr = unix.IoctlSetWinsize(int(fd), unix.TIOCSWINSZ, &unix.Winsize{Col: w.Cols, Row: w.Rows})
	}); err != nil {
		return err
	}
	return ioErr
}

// hostFrame handles a host frame after STARTED. It returns a RESULT to
// report after containment, or nil to continue.
func (s *session) hostFrame(ev frameEvent) *proto.Result {
	if ev.err == io.EOF {
		return s.result(proto.StatusCancelled, proto.EffectsPossible) // host loss
	}
	if ev.err != nil {
		return errorResult(s, proto.KindProtocol, proto.EffectsPossible)
	}
	switch ev.f.Type {
	case proto.FrameCancel:
		return s.result(proto.StatusCancelled, proto.EffectsPossible)
	case proto.FrameData:
		if s.mode != proto.ModeExec && s.mode != proto.ModeWrite && s.mode != proto.ModeConnect || s.ended {
			break
		}
		n := int64(len(ev.f.Payload))
		if s.received+n > s.granted.Load() {
			break // beyond the credit window
		}
		s.received += n
		s.q.push(ev.f.Payload)
		return nil
	case proto.FrameEnd:
		if s.mode != proto.ModeExec && s.mode != proto.ModeWrite || s.ended {
			break
		}
		s.ended = true
		s.q.closeInput()
		return nil
	case proto.FrameResize:
		if s.mode != proto.ModeConnect {
			break
		}
		w, err := proto.ParseWinSize(ev.f.Payload)
		if err != nil {
			break
		}
		_ = setWinSize(s.master, w)
		return nil
	}
	return errorResult(s, proto.KindProtocol, proto.EffectsPossible)
}
