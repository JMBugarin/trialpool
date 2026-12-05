//go:build linux

package sysx

import (
	"fmt"
	"os"
	"runtime"
	"slices"
	"strconv"

	"github.com/JMBugarin/trialpool/launcher/internal/stagewire"
	"golang.org/x/sys/unix"
)

// CurrentCreds reads the calling thread's credentials. Groups is the
// effective group set the kernel checks access against: the effective GID
// plus the supplementary groups. Runtimes differ on whether the supplementary
// list repeats the primary GID, and that difference grants nothing.
func CurrentCreds() (stagewire.Creds, error) {
	var c stagewire.Creds
	ru, eu, su := unix.Getresuid()
	rg, eg, sg := unix.Getresgid()
	c.RUID, c.EUID, c.SUID = uint32(ru), uint32(eu), uint32(su)
	c.RGID, c.EGID, c.SGID = uint32(rg), uint32(eg), uint32(sg)
	gs, err := unix.Getgroups()
	if err != nil {
		return stagewire.Creds{}, fmt.Errorf("getgroups: %w", err)
	}
	c.Groups = make([]uint32, 0, len(gs)+1)
	c.Groups = append(c.Groups, uint32(eg))
	for _, g := range gs {
		c.Groups = append(c.Groups, uint32(g))
	}
	slices.Sort(c.Groups)
	c.Groups = slices.Compact(c.Groups)
	return c, nil
}

// Uniform returns credentials with every ID set to uid or gid, and the
// effective group set gid plus groups.
func Uniform(uid, gid uint32, groups []uint32) stagewire.Creds {
	g := append(slices.Clone(groups), gid)
	slices.Sort(g)
	return stagewire.Creds{RUID: uid, EUID: uid, SUID: uid, RGID: gid, EGID: gid, SGID: gid, Groups: slices.Compact(g)}
}

// Equal reports whether a and b are identical.
func Equal(a, b stagewire.Creds) bool {
	return a.RUID == b.RUID && a.EUID == b.EUID && a.SUID == b.SUID &&
		a.RGID == b.RGID && a.EGID == b.EGID && a.SGID == b.SGID &&
		slices.Equal(a.Groups, b.Groups)
}

// NoNewPrivs reads the calling thread's no_new_privs flag.
func NoNewPrivs() (bool, error) {
	v, err := unix.PrctlRetInt(unix.PR_GET_NO_NEW_PRIVS, 0, 0, 0, 0)
	if err != nil {
		return false, err
	}
	return v == 1, nil
}

// SetNoNewPrivs sets no_new_privs on the calling thread and verifies it.
func SetNoNewPrivs() error {
	if err := unix.Prctl(unix.PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0); err != nil {
		return err
	}
	on, err := NoNewPrivs()
	if err != nil {
		return err
	}
	if !on {
		return unix.EPERM
	}
	return nil
}

// MarkCloexec sets FD_CLOEXEC on every open descriptor above 2, so nothing
// leaks into an executed program.
func MarkCloexec() error {
	d, err := os.Open("/proc/self/fd")
	if err != nil {
		return err
	}
	dfd := int(d.Fd())
	names, err := d.Readdirnames(-1)
	if err != nil {
		d.Close()
		return err
	}
	for _, n := range names {
		fd, err := strconv.Atoi(n)
		if err != nil || fd <= 2 || fd == dfd {
			continue
		}
		if _, err := unix.FcntlInt(uintptr(fd), unix.F_SETFD, unix.FD_CLOEXEC); err != nil && err != unix.EBADF {
			d.Close()
			return fmt.Errorf("set FD_CLOEXEC on %d: %w", fd, err)
		}
	}
	return d.Close()
}

// Pollable puts fd in non-blocking mode and wraps it, so reads and writes go
// through the runtime poller and accept deadlines and Close interrupts them.
func Pollable(fd int, name string) *os.File {
	_ = unix.SetNonblock(fd, true)
	return os.NewFile(uintptr(fd), name)
}

// Pipe returns a pipe whose ends are close-on-exec and blocking. Wrap the
// launcher's own end with Pollable; pass the other end to a child.
func Pipe() (r, w int, err error) {
	var p [2]int
	if err := unix.Pipe2(p[:], unix.O_CLOEXEC); err != nil {
		return -1, -1, err
	}
	return p[0], p[1], nil
}

// Release returns the kernel release.
func Release() string {
	var u unix.Utsname
	if err := unix.Uname(&u); err != nil {
		return ""
	}
	return unix.ByteSliceToString(u.Release[:])
}

// SetComm sets the calling thread's task name.
func SetComm(name string) error {
	b := append([]byte(name), 0)
	err := unix.Prctl(unix.PR_SET_NAME, uintptr(unsafePointer(b)), 0, 0, 0)
	runtime.KeepAlive(b)
	return err
}
