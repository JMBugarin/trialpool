//go:build linux

// Package boot is the task container's first process. It publishes the
// incarnation nonce, starts the image's program in the container's working
// directory, forwards signals to it and reaps every orphan, as Docker's
// "init: true" does. It exits with the program's status.
package boot

import (
	"errors"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/JMBugarin/trialpool/launcher/internal/config"
	"github.com/JMBugarin/trialpool/launcher/internal/instance"
	"github.com/JMBugarin/trialpool/launcher/internal/pathsearch"
	"golang.org/x/sys/unix"
)

// Main runs boot with args after the subcommand: "--" then the program's
// argv. An empty argv waits for SIGTERM or SIGINT and exits 0, which keeps a
// container alive whose image has no long-running program.
func Main(args []string) int {
	if len(args) == 0 || args[0] != "--" {
		fmt.Fprintln(os.Stderr, "usage: launcher boot -- [program [args...]]")
		return 2
	}
	argv := args[1:]
	cfg, err := config.FromEnv(false)
	if err != nil {
		fmt.Fprintf(os.Stderr, "launcher boot: %v\n", err)
		return 1
	}
	if err := instance.Create(cfg.InstanceDir); err != nil {
		fmt.Fprintf(os.Stderr, "launcher boot: %v\n", err)
		return 1
	}
	if os.Getpid() != 1 {
		// Below another init, still collect this subtree's orphans.
		_ = unix.Prctl(unix.PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0)
	}

	sigs := make(chan os.Signal, 32)
	signal.Notify(sigs)
	if len(argv) == 0 {
		return pause(sigs)
	}

	path, err := resolve(argv[0])
	if err != nil {
		fmt.Fprintf(os.Stderr, "launcher boot: %v\n", err)
		return 127
	}
	cwd, err := os.Getwd()
	if err != nil {
		cwd = "/"
	}
	pid, err := syscall.ForkExec(path, argv, &syscall.ProcAttr{
		Dir:   cwd,
		Env:   os.Environ(),
		Files: []uintptr{0, 1, 2},
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "launcher boot: start the program: %v\n", err)
		if errors.Is(err, unix.EACCES) || errors.Is(err, unix.EPERM) {
			return 126
		}
		return 127
	}
	for sig := range sigs {
		switch sig {
		case syscall.SIGCHLD:
			if status, done := reap(pid); done {
				return status
			}
		case syscall.SIGURG, syscall.SIGPIPE:
			// Runtime preemption and broken pipes are not for the program.
		default:
			_ = unix.Kill(pid, sig.(syscall.Signal))
		}
	}
	return 0
}

// resolve finds argv[0] as a container runtime does: a name with a slash is
// used as given, otherwise PATH is searched.
func resolve(name string) (string, error) {
	path, hasPath := os.LookupEnv("PATH")
	var last error = unix.ENOENT
	for _, c := range pathsearch.Candidates(name, path, hasPath) {
		var st unix.Stat_t
		if err := unix.Stat(c, &st); err != nil {
			last = err
			continue
		}
		if st.Mode&unix.S_IFMT == unix.S_IFREG && unix.Access(c, unix.X_OK) == nil {
			return c, nil
		}
		last = unix.EACCES
	}
	return "", fmt.Errorf("program not found or not executable: %w", last)
}

// reap collects every exited child and reports the program's status once it
// has exited.
func reap(program int) (int, bool) {
	status, done := 0, false
	for {
		var ws unix.WaitStatus
		pid, err := unix.Wait4(-1, &ws, unix.WNOHANG, nil)
		if err == unix.EINTR {
			continue
		}
		if err != nil || pid <= 0 {
			return status, done
		}
		if pid == program {
			done = true
			if ws.Signaled() {
				status = 128 + int(ws.Signal())
			} else {
				status = ws.ExitStatus()
			}
		}
	}
}

func pause(sigs chan os.Signal) int {
	for sig := range sigs {
		switch sig {
		case syscall.SIGTERM, syscall.SIGINT:
			return 0
		case syscall.SIGCHLD:
			reap(-1)
		}
	}
	return 0
}
