//go:build linux

// Package install copies the launcher into the task container's mount and
// installs trusted scorer fixtures.
package install

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"golang.org/x/sys/unix"
)

// Launcher copies the running binary to dest (absolute), verifies the copy
// and makes it mode 0555. It replaces dest atomically.
func Launcher(args []string) int {
	if len(args) != 1 || !strings.HasPrefix(args[0], "/") {
		fmt.Fprintln(os.Stderr, "usage: launcher install /absolute/destination")
		return 2
	}
	sum, err := installLauncher(args[0])
	if err != nil {
		fmt.Fprintf(os.Stderr, "launcher install: %v\n", err)
		return 1
	}
	fmt.Printf("installed sha256:%s\n", sum)
	return 0
}

func installLauncher(dest string) (string, error) {
	src, err := os.Open("/proc/self/exe")
	if err != nil {
		return "", err
	}
	defer src.Close()
	dir, base := filepath.Dir(dest), filepath.Base(dest)
	dfd, err := unix.Open(dir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return "", fmt.Errorf("open destination directory: %w", err)
	}
	defer unix.Close(dfd)
	tmp := "." + base + ".tmp-" + randomHex()
	fd, err := unix.Openat(dfd, tmp, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o700)
	if err != nil {
		return "", fmt.Errorf("create temporary file: %w", err)
	}
	out := os.NewFile(uintptr(fd), tmp)
	h := sha256.New()
	_, err = io.Copy(io.MultiWriter(out, h), src)
	if err == nil {
		err = out.Sync()
	}
	if cerr := out.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		unix.Unlinkat(dfd, tmp, 0)
		return "", fmt.Errorf("copy: %w", err)
	}
	want := h.Sum(nil)
	// Verify the copy by reading it back.
	vfd, err := unix.Openat(dfd, tmp, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		unix.Unlinkat(dfd, tmp, 0)
		return "", err
	}
	vf := os.NewFile(uintptr(vfd), tmp)
	vh := sha256.New()
	_, err = io.Copy(vh, vf)
	vf.Close()
	if err != nil || !bytes.Equal(vh.Sum(nil), want) {
		unix.Unlinkat(dfd, tmp, 0)
		return "", errors.New("the copy does not match the source")
	}
	if err := unix.Fchmodat(dfd, tmp, 0o555, 0); err != nil {
		unix.Unlinkat(dfd, tmp, 0)
		return "", err
	}
	if err := unix.Renameat(dfd, tmp, dfd, base); err != nil {
		unix.Unlinkat(dfd, tmp, 0)
		return "", err
	}
	if err := unix.Fsync(dfd); err != nil {
		return "", err
	}
	return hex.EncodeToString(want), nil
}

func randomHex() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// ScorerRoot is the dedicated scorer volume.
const ScorerRoot = "/.trialpool-scorer"

// Scorer writes stdin to ScorerRoot/<relative destination> as root: every
// directory 0700 and the file 0600, root-owned from first visibility,
// without following symbolic links (section 14.4).
func Scorer(args []string) int {
	if len(args) != 1 {
		fmt.Fprintln(os.Stderr, "usage: launcher install-scorer relative/destination < contents")
		return 2
	}
	if err := installScorer(ScorerRoot, args[0], os.Stdin); err != nil {
		fmt.Fprintf(os.Stderr, "launcher install-scorer: %v\n", err)
		return 1
	}
	return 0
}

func installScorer(root, rel string, contents io.Reader) error {
	if unix.Geteuid() != 0 {
		return errors.New("must run as root")
	}
	unix.Umask(0o077)
	comps := strings.Split(rel, "/")
	for _, c := range comps {
		if c == "" || c == "." || c == ".." {
			return errors.New("destination must be a relative path without empty, . or .. components")
		}
	}
	var rootSt unix.Stat_t
	if err := unix.Stat("/", &rootSt); err != nil {
		return err
	}
	if rootSt.Uid != 0 || rootSt.Mode&0o022 != 0 {
		return errors.New("the container root directory is not root-owned and protected")
	}
	dfd, err := unix.Open(root, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return fmt.Errorf("open the scorer root: %w", err)
	}
	if err := checkDir(dfd); err != nil {
		unix.Close(dfd)
		return fmt.Errorf("scorer root: %w", err)
	}
	for _, c := range comps[:len(comps)-1] {
		next, err := unix.Openat(dfd, c, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		if err == unix.ENOENT {
			if err := unix.Mkdirat(dfd, c, 0o700); err != nil && err != unix.EEXIST {
				unix.Close(dfd)
				return fmt.Errorf("create directory: %w", err)
			}
			next, err = unix.Openat(dfd, c, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		}
		unix.Close(dfd)
		if err != nil {
			return fmt.Errorf("open directory: %w", err)
		}
		dfd = next
		if err := checkDir(dfd); err != nil {
			unix.Close(dfd)
			return err
		}
	}
	defer unix.Close(dfd)
	name := comps[len(comps)-1]
	tmp := ".tp-" + randomHex()
	fd, err := unix.Openat(dfd, tmp, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
	if err != nil {
		return fmt.Errorf("create file: %w", err)
	}
	f := os.NewFile(uintptr(fd), tmp)
	_, err = io.Copy(f, contents)
	if err == nil {
		err = f.Sync()
	}
	if err == nil {
		var st unix.Stat_t
		if err = unix.Fstat(fd, &st); err == nil && (st.Uid != 0 || st.Gid != 0 || st.Mode&0o7777 != 0o600 || st.Mode&unix.S_IFMT != unix.S_IFREG) {
			err = errors.New("new file has unexpected ownership or mode")
		}
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = unix.Renameat(dfd, tmp, dfd, name)
	}
	if err != nil {
		unix.Unlinkat(dfd, tmp, 0)
		return fmt.Errorf("write file: %w", err)
	}
	return unix.Fsync(dfd)
}

// checkDir requires a root-owned directory with mode 0700.
func checkDir(fd int) error {
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return err
	}
	if st.Uid != 0 || st.Gid != 0 || st.Mode&0o7777 != 0o700 {
		return fmt.Errorf("directory is not root:root 0700")
	}
	return nil
}
