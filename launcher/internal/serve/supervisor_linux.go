//go:build linux

package serve

import (
	"errors"
	"fmt"
	"os"
	"os/signal"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"
	"unsafe"

	"github.com/JMBugarin/trialpool/launcher/internal/stagewire"
	"github.com/JMBugarin/trialpool/launcher/internal/sysx"
	"golang.org/x/sys/unix"
)

// Containment budgets (section 7.4).
const (
	termGrace  = 5 * time.Second
	killBudget = 5 * time.Second
	// reapGrace is the least time left to reap after the kill phase.
	reapGrace = 500 * time.Millisecond
	scanPause = 20 * time.Millisecond
)

// forceFallback is empty in release builds. The integration tests link a
// second launcher with -X .../serve.forceFallback=pidfd,children to run the
// paths for kernels without pidfds or /proc children files.
var forceFallback string

// exitInfo describes how stage 1, or the program it became, exited.
type exitInfo struct {
	signaled bool
	code     int // exit status, or the signal number when signaled
	// committed is true when the task name changed from the stage 1
	// marker, which execve does only after its point of no return.
	committed bool
}

func (e exitInfo) String() string {
	if e.signaled {
		return fmt.Sprintf("signal %d", e.code)
	}
	return fmt.Sprintf("exit status %d", e.code)
}

// outcome is a containment result.
type outcome struct {
	verified  bool
	survivors *int
	why       string // diagnostic when not verified
}

// childInfo is the SIGCHLD layout of siginfo_t on 64-bit Linux.
type childInfo struct {
	Signo  int32
	Errno  int32
	Code   int32
	_      int32
	Pid    int32
	UID    uint32
	Status int32
	_      [100]byte
}

const (
	cldExited = 1
	cldKilled = 2
	cldDumped = 3
)

func waitid(idtype, id int, info *childInfo, options int) error {
	*info = childInfo{}
	for {
		err := unix.Waitid(idtype, id, (*unix.Siginfo)(unsafe.Pointer(info)), options, nil)
		if err != unix.EINTR {
			return err
		}
	}
}

// supervisor is the single wait owner. One goroutine, locked to the OS
// thread that forked stage 1 (the parent-death signal follows that thread),
// starts stage 1, reaps every child and runs containment.
type supervisor struct {
	self   int
	leader int
	pidfd  bool
	exited chan exitInfo // receives the leader's exit once
	cmds   chan func()
	quit   chan struct{}
	done   chan struct{}
	// procChildren is true when /proc/<pid>/task/<tid>/children exists.
	procChildren bool
	gone         bool   // leader exited (kept unreaped as the group anchor)
	reaped       bool   // leader reaped
	failure      bool   // a signal could not be delivered or verified
	failureWhy   string // the first such failure, for diagnostics
}

func (s *supervisor) fail(format string, args ...any) {
	if !s.failure {
		s.failureWhy = fmt.Sprintf(format, args...)
	}
	s.failure = true
}

// spawn starts stage 1 from a supervisor goroutine.
func spawn(exe string, attr *syscall.ProcAttr) (*supervisor, error) {
	s := &supervisor{
		self:  os.Getpid(),
		pidfd: sysx.PidfdSupported() && !strings.Contains(forceFallback, "pidfd"),
		procChildren: func() bool {
			_, err := os.Stat("/proc/self/task/" + strconv.Itoa(os.Getpid()) + "/children")
			return err == nil && !strings.Contains(forceFallback, "children")
		}(),
		exited: make(chan exitInfo, 1),
		cmds:   make(chan func()),
		quit:   make(chan struct{}),
		done:   make(chan struct{}),
	}
	started := make(chan error, 1)
	go func() {
		// Never unlocked: if this thread ended while stage 1 ran, the
		// parent-death signal would kill it.
		runtime.LockOSThread()
		defer close(s.done)
		sigchld := make(chan os.Signal, 16)
		signal.Notify(sigchld, syscall.SIGCHLD)
		defer signal.Stop(sigchld)
		pid, err := syscall.ForkExec(exe, []string{exe, stagewire.Subcommand}, attr)
		if err != nil {
			started <- err
			return
		}
		s.leader = pid
		started <- nil
		tick := time.NewTicker(250 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-sigchld:
				s.poll()
			case <-tick.C:
				s.poll()
			case f := <-s.cmds:
				f()
			case <-s.quit:
				s.poll()
				s.reapLeader(false)
				return
			}
		}
	}()
	if err := <-started; err != nil {
		return nil, err
	}
	return s, nil
}

// run executes f on the supervisor goroutine and waits for it.
func (s *supervisor) run(f func()) bool {
	finished := make(chan struct{})
	select {
	case s.cmds <- func() { f(); close(finished) }:
	case <-s.done:
		return false
	}
	<-finished
	return true
}

// stop reaps the leader if it has exited and ends the supervisor. Programs
// left running in the background (as Docker allows) are not waited for.
func (s *supervisor) stop() {
	select {
	case <-s.quit:
	default:
		close(s.quit)
	}
	select {
	case <-s.done:
	case <-time.After(time.Second):
	}
}

// poll records the leader's exit without reaping it and reaps every other
// exited child.
func (s *supervisor) poll() {
	if !s.gone && !s.reaped {
		var info childInfo
		if waitid(unix.P_PID, s.leader, &info, unix.WEXITED|unix.WNOHANG|unix.WNOWAIT) == nil && int(info.Pid) == s.leader {
			s.gone = true
			ex := exitInfo{code: int(info.Status)}
			ex.signaled = info.Code == cldKilled || info.Code == cldDumped
			// The zombie keeps its task name.
			if p, err := sysx.ReadStat(s.leader); err == nil {
				ex.committed = p.Comm != stagewire.CommMarker
			}
			s.exited <- ex
		}
	}
	for _, pid := range s.children() {
		if pid != s.leader {
			var info childInfo
			_ = waitid(unix.P_PID, pid, &info, unix.WEXITED|unix.WNOHANG)
		}
	}
}

// children lists this process's direct children. Adopted orphans may hang
// off any of its threads.
func (s *supervisor) children() []int {
	var out []int
	if s.procChildren {
		tasks, err := os.ReadDir("/proc/self/task")
		if err == nil {
			for _, t := range tasks {
				b, err := os.ReadFile("/proc/self/task/" + t.Name() + "/children")
				if err != nil {
					if errors.Is(err, os.ErrNotExist) {
						continue // the thread exited
					}
					goto scan
				}
				for _, f := range strings.Fields(string(b)) {
					if pid, err := strconv.Atoi(f); err == nil {
						out = append(out, pid)
					}
				}
			}
			return out
		}
	}
scan:
	all, err := sysx.Scan()
	if err != nil {
		return nil
	}
	out = out[:0]
	for pid, p := range all {
		if p.PPID == s.self {
			out = append(out, pid)
		}
	}
	return out
}

func (s *supervisor) reapLeader(block bool) {
	if s.reaped {
		return
	}
	opts := unix.WEXITED
	if !block {
		opts |= unix.WNOHANG
	}
	var info childInfo
	if waitid(unix.P_PID, s.leader, &info, opts) == nil && int(info.Pid) == s.leader {
		s.reaped = true
	}
}

// reapAll reaps every exited child and reports whether none is left
// (ECHILD).
func (s *supervisor) reapAll() bool {
	for i := 0; i < 1<<16; i++ {
		var info childInfo
		err := waitid(unix.P_ALL, 0, &info, unix.WEXITED|unix.WNOHANG)
		if err == unix.ECHILD {
			return true
		}
		if err != nil || info.Pid == 0 {
			return false // a child has not exited yet
		}
		if int(info.Pid) == s.leader {
			s.reaped = true
		}
	}
	return false
}

// liveDescendants scans /proc for live processes below this one.
func (s *supervisor) liveDescendants() ([]sysx.ProcInfo, error) {
	all, err := sysx.Scan()
	if err != nil {
		return nil, err
	}
	var live []sysx.ProcInfo
	for _, p := range sysx.Descendants(all, s.self) {
		if p.Live() {
			live = append(live, p)
		}
	}
	return live, nil
}

// signalGroup signals stage 1's process group. The unreaped leader keeps
// the group ID from being reused.
func (s *supervisor) signalGroup(sig unix.Signal) {
	if s.reaped {
		return
	}
	if err := unix.Kill(-s.leader, sig); err != nil && err != unix.ESRCH {
		s.fail("signal group %d with %v: %v", s.leader, sig, err)
	}
}

// signal sends sig to p only while p is provably the same process and still
// below this one.
func (s *supervisor) signal(p sysx.ProcInfo, sig unix.Signal) {
	if s.pidfd {
		fd, err := unix.PidfdOpen(p.PID, 0)
		if err != nil {
			if !sysx.Gone(p) {
				s.fail("pidfd_open %d: %v", p.PID, err)
			}
			return
		}
		defer unix.Close(fd)
		// Recheck identity and ancestry after opening the pidfd. A process
		// caught mid-reparenting is found again by the next scan.
		if !sysx.ChainReaches(p, s.self) {
			return
		}
		if err := unix.PidfdSendSignal(fd, sig, nil, 0); err != nil && err != unix.ESRCH {
			s.fail("pidfd_send_signal %d %v: %v", p.PID, sig, err)
		}
		return
	}
	// Without pidfds only a direct child, held unreaped by this single wait
	// owner, can be signalled by PID. Deeper processes are reached by
	// killing their ancestors, after which this process adopts them.
	if p.PPID != s.self {
		return
	}
	var info childInfo
	if err := waitid(unix.P_PID, p.PID, &info, unix.WEXITED|unix.WNOHANG|unix.WNOWAIT); err != nil || info.Pid != 0 {
		return // not a child, or already exited
	}
	if err := unix.Kill(p.PID, sig); err != nil && err != unix.ESRCH {
		s.fail("kill %d %v: %v", p.PID, sig, err)
	}
}

// contain terminates stage 1's group and every descendant, then verifies
// that nothing below this process is left (section 7.4).
func (s *supervisor) contain() outcome {
	var out outcome
	if !s.run(func() { out = s.containLocked() }) {
		return outcome{why: "supervisor stopped"}
	}
	return out
}

func (s *supervisor) containLocked() outcome {
	// 1. TERM the group and every verified descendant, including ones
	// adopted along the way; allow 5 s.
	type key struct {
		pid   int
		start uint64
	}
	termed := map[key]bool{}
	s.signalGroup(unix.SIGTERM)
	deadline := time.Now().Add(termGrace)
	var lastLive []sysx.ProcInfo
	var lastErr error
	for {
		live, err := s.liveDescendants()
		lastLive, lastErr = live, err
		if err == nil && len(live) == 0 {
			break
		}
		for _, p := range live {
			if k := (key{p.PID, p.Start}); !termed[k] {
				termed[k] = true
				s.signal(p, unix.SIGTERM)
			}
		}
		if !time.Now().Before(deadline) {
			break
		}
		time.Sleep(scanPause)
		s.poll()
	}

	// 2. Stop, then kill, whatever remains, rescanning until nothing is left
	// or the budget ends.
	deadline = time.Now().Add(killBudget)
	for {
		s.signalGroup(unix.SIGKILL)
		live, err := s.liveDescendants()
		if err != nil {
			s.fail("scan: %v", err)
		}
		for _, p := range live {
			s.signal(p, unix.SIGSTOP)
		}
		if live, err = s.liveDescendants(); err == nil {
			for _, p := range live {
				s.signal(p, unix.SIGKILL)
			}
		}
		s.poll()
		if live, err := s.liveDescendants(); err == nil && len(live) == 0 {
			break
		}
		if !time.Now().Before(deadline) {
			break
		}
		time.Sleep(scanPause)
	}

	// 3. Reap everything and verify. A killed process can take a moment to
	// become reapable, so retry within the remaining budget.
	reapBy := deadline
	if floor := time.Now().Add(reapGrace); reapBy.Before(floor) {
		reapBy = floor
	}
	echild := false
	for {
		s.poll()
		s.reapLeader(false)
		if echild = s.reapAll(); echild && s.reaped {
			break
		}
		if !time.Now().Before(reapBy) {
			break
		}
		time.Sleep(scanPause)
	}
	live, err := s.liveDescendants()
	if err != nil {
		return outcome{why: "final scan: " + err.Error()}
	}
	n := len(live)
	out := outcome{verified: echild && n == 0 && !s.failure && s.reaped, survivors: &n}
	if !out.verified {
		out.why = fmt.Sprintf("echild=%v live=%d reaped=%v failure=%q; after TERM: %s",
			echild, n, s.reaped, s.failureWhy, describeLive(lastLive, lastErr))
	}
	return out
}

// describeLive summarizes a scan for diagnostics: at most eight processes,
// with PID, state and task name only.
func describeLive(live []sysx.ProcInfo, err error) string {
	if err != nil {
		return "scan error: " + err.Error()
	}
	var b strings.Builder
	fmt.Fprintf(&b, "%d live", len(live))
	for i, p := range live {
		if i == 8 {
			b.WriteString(" ...")
			break
		}
		fmt.Fprintf(&b, " [%d %c %q]", p.PID, p.State, p.Comm)
	}
	return b.String()
}

// verifyQuiet checks, without signalling, that stage 1 is gone and nothing
// is left below this process.
func (s *supervisor) verifyQuiet() outcome {
	var out outcome
	if !s.run(func() {
		s.poll()
		s.reapLeader(false)
		live, err := s.liveDescendants()
		if err != nil {
			out.why = "scan: " + err.Error()
			return
		}
		n := len(live)
		out = outcome{verified: n == 0 && s.reaped, survivors: &n}
		if !out.verified {
			out.why = fmt.Sprintf("live=%d reaped=%v", n, s.reaped)
		}
	}) {
		return outcome{why: "supervisor stopped"}
	}
	return out
}
