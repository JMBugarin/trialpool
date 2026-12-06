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
	"github.com/JMBugarin/trialpool/launcher/internal/sandboxd"
	"golang.org/x/sys/unix"
)

const usage = "usage: launcher boot [--sandboxd-auth FILE --sandboxd-state DIR] -- [program [args...]]"

// Main runs boot with args after the subcommand: options, "--", then the
// program's argv. An empty argv waits for SIGTERM or SIGINT and exits 0,
// which keeps a container alive whose image has no long-running program.
//
// For the sandbox-router transport (DESIGN.md, 10.1) the program is sandboxd
// and two options are set: --sandboxd-auth names the token digest the
// trusted init container published, which boot appends as
// --auth-token-sha256; --sandboxd-state names a Pod-lifetime directory where
// boot creates a start marker by exclusive creation first, so sandboxd starts
// at most once per Pod.
func Main(args []string) int {
	var authFile, stateDir string
	for len(args) > 0 && args[0] != "--" {
		if len(args) < 2 {
			fmt.Fprintln(os.Stderr, usage)
			return 2
		}
		switch args[0] {
		case "--sandboxd-auth":
			authFile = args[1]
		case "--sandboxd-state":
			stateDir = args[1]
		default:
			fmt.Fprintln(os.Stderr, usage)
			return 2
		}
		args = args[2:]
	}
	if len(args) == 0 || (authFile == "") != (stateDir == "") {
		fmt.Fprintln(os.Stderr, usage)
		return 2
	}
	argv := args[1:]
	if authFile != "" && len(argv) == 0 {
		fmt.Fprintln(os.Stderr, "launcher boot: --sandboxd-auth needs the sandboxd program")
		return 2
	}
	cfg, err := config.FromEnv(false)
	if err != nil {
		fmt.Fprintf(os.Stderr, "launcher boot: %v\n", err)
		return 1
	}
	if err := instance.Create(cfg.InstanceDir); err != nil {
		fmt.Fprintf(os.Stderr, "launcher boot: %v\n", err)
		return 1
	}
	if authFile != "" {
		digest, err := sandboxd.ReadDigest(authFile)
		if err != nil {
			fmt.Fprintf(os.Stderr, "launcher boot: %v\n", err)
			return 1
		}
		if err := sandboxd.MarkStarted(stateDir); err != nil {
			fmt.Fprintf(os.Stderr, "launcher boot: %v\n", err)
			return 1
		}
		argv = append(append([]string(nil), argv...), sandboxd.DigestFlag+digest)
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
