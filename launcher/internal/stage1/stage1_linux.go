//go:build linux

// Package stage1 runs one operation under the verified target identity.
//
// Stage 0 starts this code as the same binary with the target credentials,
// a new session and process group, and SIGKILL as its parent-death signal.
// Stage 1 verifies its credentials and no_new_privs on the locked main
// thread, reports record 1, waits for the operation, and then performs every
// caller-controlled syscall (chdir, open, mkdir, execve) on that thread.
package stage1

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/signal"
	"runtime"
	"strings"
	"syscall"

	"github.com/JMBugarin/trialpool/launcher/internal/pathsearch"
	"github.com/JMBugarin/trialpool/launcher/internal/proto"
	"github.com/JMBugarin/trialpool/launcher/internal/stagewire"
	"github.com/JMBugarin/trialpool/launcher/internal/sysx"
	"golang.org/x/sys/unix"
)

// Exit statuses. Stage 0 relies on records, not these, except to tell an
// ordinary exit from a signal.
const (
	exitFailed   = 1
	exitInternal = 70
)

type worker struct {
	status *os.File
	bind   stagewire.BindRequest
}

// Main runs stage 1 and returns its exit status. It must run on the main
// thread, locked by the caller's init.
func Main() int {
	// Until execve this task carries a name no executable can have.
	_ = sysx.SetComm(stagewire.CommMarker)
	// Nothing stage 1 holds may reach the executed program.
	if err := sysx.MarkCloexec(); err != nil {
		return exitInternal
	}
	// SIGHUP and SIGINT can arrive ignored from further up; catching them
	// makes execve reset them to the default action. Stage 1 never outlives
	// such a signal during setup.
	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, syscall.SIGHUP, syscall.SIGINT)
	go func() {
		s := <-sigs
		os.Exit(128 + int(s.(syscall.Signal)))
	}()

	w := &worker{status: os.NewFile(stagewire.FDStatus, "status")}
	req := os.NewFile(stagewire.FDRequest, "request")

	typ, p, err := stagewire.Read(req, stagewire.MaxRequest)
	if err != nil || typ != stagewire.ReqBind || json.Unmarshal(p, &w.bind) != nil {
		return exitInternal
	}
	// The parent-death signal is armed after the credential change; a
	// different parent means stage 0 is already gone.
	if os.Getppid() != w.bind.Parent {
		return exitInternal
	}
	cur, err := sysx.CurrentCreds()
	if err != nil {
		w.fail(proto.KindInternal, err, "getgroups")
		return exitInternal
	}
	if !sysx.Equal(cur, w.bind.Expect) {
		w.fail(proto.KindUserNotSupported, nil, "")
		return exitFailed
	}
	if w.bind.NoNewPrivs {
		if err := sysx.SetNoNewPrivs(); err != nil {
			w.fail(proto.KindUserNotSupported, err, "prctl")
			return exitFailed
		}
	}
	if !w.record(stagewire.RecVerified, nil) {
		return exitInternal
	}

	typ, p, err = stagewire.Read(req, stagewire.MaxRequest)
	if err == io.EOF {
		return 0 // stage 0 abandoned the operation before HEADER
	}
	var op stagewire.OpRequest
	if err != nil || typ != stagewire.ReqOp || json.Unmarshal(p, &op) != nil {
		return exitInternal
	}
	req.Close()

	switch w.bind.Mode {
	case proto.ModeExec, proto.ModeConnect:
		return w.exec(&op)
	case proto.ModeRead:
		return w.read(&op)
	case proto.ModeWrite:
		return w.write(&op)
	case proto.ModeProbe:
		return w.probe(&op)
	}
	return exitInternal
}

func (w *worker) record(typ byte, payload []byte) bool {
	return stagewire.Write(w.status, typ, payload) == nil
}

func (w *worker) fail(kind string, err error, syscallName string) {
	rec := stagewire.ErrorRecord{Kind: kind}
	var errno unix.Errno
	if errors.As(err, &errno) && errno != 0 {
		rec.Errno = proto.Ptr(int(errno))
	}
	if syscallName != "" {
		rec.Syscall = proto.Ptr(syscallName)
	}
	b, _ := json.Marshal(rec)
	w.record(stagewire.RecError, b)
}

// join resolves p against base without normalizing either.
func join(base, p []byte) string {
	if len(p) > 0 && p[0] == '/' {
		return string(p)
	}
	if bytes.Equal(base, []byte("/")) {
		return "/" + string(p)
	}
	return string(base) + "/" + string(p)
}

func strs(bs [][]byte) []string {
	out := make([]string, len(bs))
	for i, b := range bs {
		out[i] = string(b)
	}
	return out
}

// lookupEnv returns the first value of name, as getenv does.
func lookupEnv(env []string, name string) (string, bool) {
	for _, kv := range env {
		if k, v, ok := strings.Cut(kv, "="); ok && k == name {
			return v, true
		}
	}
	return "", false
}

func (w *worker) exec(op *stagewire.OpRequest) int {
	dir := string(op.Workdir)
	if op.HasCwd {
		dir = join(op.Workdir, op.Cwd)
	}
	if err := unix.Chdir(dir); err != nil {
		w.fail(proto.KindCwd, err, "chdir")
		return exitFailed
	}
	if w.bind.Mode == proto.ModeConnect {
		// Stage 1 leads a new session with no terminal; make the PTY slave
		// its controlling terminal and its standard streams.
		if err := unix.IoctlSetInt(stagewire.FDPTY, unix.TIOCSCTTY, 0); err != nil {
			w.fail(proto.KindInternal, err, "ioctl")
			return exitInternal
		}
		for fd := 0; fd <= 2; fd++ {
			if err := unix.Dup3(stagewire.FDPTY, fd, 0); err != nil {
				w.fail(proto.KindInternal, err, "dup3")
				return exitInternal
			}
		}
		unix.Close(stagewire.FDPTY)
	}

	argv := strs(op.Argv)
	env := strs(op.Env)
	path, hasPath := lookupEnv(env, "PATH")
	candidates := pathsearch.Candidates(argv[0], path, hasPath)

	// The program starts with no blocked signals. Caught signals reset to
	// the default action across execve.
	var none unix.Sigset_t
	if err := unix.PthreadSigmask(unix.SIG_SETMASK, &none, nil); err != nil {
		w.fail(proto.KindInternal, err, "rt_sigprocmask")
		return exitInternal
	}

	// execvp: skip ENOENT and ENOTDIR, remember EACCES, stop on anything
	// else.
	sawEACCES := false
	var last error = unix.ENOENT
search:
	for _, c := range candidates {
		if !w.record(stagewire.RecExecAttempt, nil) {
			return exitInternal
		}
		err := unix.Exec(c, argv, env)
		switch err {
		case unix.ENOENT, unix.ENOTDIR:
			last = err
		case unix.EACCES:
			sawEACCES = true
		default:
			last = err
			break search
		}
	}
	if sawEACCES && (last == unix.ENOENT || last == unix.ENOTDIR) {
		last = unix.EACCES
	}
	switch last {
	case unix.ENOENT, unix.ENOTDIR:
		w.fail(proto.KindNotFound, last, "execve")
	case unix.EACCES, unix.EPERM:
		w.fail(proto.KindNoExec, last, "execve")
	default:
		w.fail(proto.KindExec, last, "execve")
	}
	return exitFailed
}

func (w *worker) read(op *stagewire.OpRequest) int {
	fd, err := unix.Open(join(op.Workdir, op.Path), unix.O_RDONLY|unix.O_NONBLOCK|unix.O_NOCTTY|unix.O_CLOEXEC, 0)
	if err != nil {
		w.fail(proto.KindFile, err, "open")
		return exitFailed
	}
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		w.fail(proto.KindFile, err, "fstat")
		return exitFailed
	}
	switch {
	case st.Mode&unix.S_IFMT == unix.S_IFDIR:
		w.fail(proto.KindIsDir, unix.EISDIR, "")
		return exitFailed
	case st.Mode&unix.S_IFMT == unix.S_IFREG && uint64(st.Size) > op.Limit:
		w.fail(proto.KindTooLarge, nil, "")
		return exitFailed
	}
	if err := clearNonblock(fd); err != nil {
		w.fail(proto.KindFile, err, "fcntl")
		return exitFailed
	}
	if !w.record(stagewire.RecOpened, nil) {
		return exitInternal
	}
	buf := make([]byte, 64<<10)
	remaining := op.Limit
	for {
		want := uint64(len(buf))
		if remaining+1 < want {
			want = remaining + 1 // one byte past LIMIT detects an oversized file
		}
		n, err := unix.Read(fd, buf[:want])
		if err == unix.EINTR {
			continue
		}
		if err != nil {
			w.fail(proto.KindFile, err, "read")
			return exitFailed
		}
		if n == 0 {
			break
		}
		if uint64(n) > remaining {
			w.fail(proto.KindTooLarge, nil, "")
			return exitFailed
		}
		remaining -= uint64(n)
		if err := writeAll(1, buf[:n]); err != nil {
			return exitInternal // stage 0 stopped reading
		}
	}
	unix.Close(1)
	if !w.record(stagewire.RecDone, nil) {
		return exitInternal
	}
	return 0
}

// mkdirParents creates the missing parents of path one at a time with mode
// 0777 less the umask, as "mkdir -p" does, without normalizing the path.
func mkdirParents(path string) error {
	end := strings.LastIndexByte(strings.TrimRight(path, "/"), '/')
	if end <= 0 {
		return nil
	}
	prefix := ""
	if path[0] == '/' {
		prefix = "/"
	}
	for _, comp := range strings.Split(path[:end], "/") {
		if comp == "" {
			continue
		}
		if prefix == "" || prefix == "/" {
			prefix += comp
		} else {
			prefix += "/" + comp
		}
		err := unix.Mkdir(prefix, 0o777)
		if err == nil {
			continue
		}
		if err != unix.EEXIST {
			return err
		}
		var st unix.Stat_t
		if err := unix.Stat(prefix, &st); err != nil {
			return err
		}
		if st.Mode&unix.S_IFMT != unix.S_IFDIR {
			return unix.ENOTDIR
		}
	}
	return nil
}

func (w *worker) write(op *stagewire.OpRequest) int {
	path := join(op.Workdir, op.Path)
	if err := mkdirParents(path); err != nil {
		w.fail(proto.KindFile, err, "mkdir")
		return exitFailed
	}
	fd, err := unix.Open(path, unix.O_WRONLY|unix.O_CREAT|unix.O_TRUNC|unix.O_NOCTTY|unix.O_CLOEXEC|unix.O_NONBLOCK, 0o666)
	if err != nil {
		w.fail(proto.KindFile, err, "open")
		return exitFailed
	}
	if err := clearNonblock(fd); err != nil {
		w.fail(proto.KindFile, err, "fcntl")
		return exitFailed
	}
	if !w.record(stagewire.RecOpened, nil) {
		return exitInternal
	}
	buf := make([]byte, 64<<10)
	for {
		n, err := unix.Read(0, buf)
		if err == unix.EINTR {
			continue
		}
		if err != nil {
			w.fail(proto.KindInternal, err, "read")
			return exitInternal
		}
		if n == 0 {
			break
		}
		if err := writeAll(fd, buf[:n]); err != nil {
			w.fail(proto.KindFile, err, "write")
			return exitFailed
		}
	}
	if err := unix.Close(fd); err != nil {
		w.fail(proto.KindFile, err, "close")
		return exitFailed
	}
	if !w.record(stagewire.RecDone, nil) {
		return exitInternal
	}
	return 0
}

func (w *worker) probe(op *stagewire.OpRequest) int {
	if err := unix.Chdir(string(op.Workdir)); err != nil {
		w.fail(proto.KindCwd, err, "chdir")
		return exitFailed
	}
	cur, err := sysx.CurrentCreds()
	if err != nil {
		w.fail(proto.KindInternal, err, "getgroups")
		return exitInternal
	}
	nnp, err := sysx.NoNewPrivs()
	if err != nil {
		w.fail(proto.KindInternal, err, "prctl")
		return exitInternal
	}
	p := proto.Probe{
		UID: cur.EUID, GID: cur.EGID, Groups: cur.Groups, NoNewPrivs: nnp,
		Arch: runtime.GOARCH, Release: sysx.Release(),
	}
	if p.Groups == nil {
		p.Groups = []uint32{}
	}
	b, err := json.Marshal(p)
	if err != nil {
		return exitInternal
	}
	if !w.record(stagewire.RecDone, b) {
		return exitInternal
	}
	return 0
}

func clearNonblock(fd int) error {
	fl, err := unix.FcntlInt(uintptr(fd), unix.F_GETFL, 0)
	if err != nil {
		return err
	}
	_, err = unix.FcntlInt(uintptr(fd), unix.F_SETFL, fl&^unix.O_NONBLOCK)
	return err
}

func writeAll(fd int, b []byte) error {
	for len(b) > 0 {
		n, err := unix.Write(fd, b)
		if err == unix.EINTR {
			continue
		}
		if err != nil {
			return err
		}
		b = b[n:]
	}
	return nil
}
