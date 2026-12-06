//go:build linux

// Package instance derives the container incarnation identity sent in HELLO.
//
// boot writes 32 random bytes to <dir>/nonce by exclusive creation in the
// container's writable root layer. The instance is
//
//	SHA256(UTF-8(pod UID) || 0x00 || UTF-8(container name) || 0x00 || nonce)
//
// A container restart gets a fresh root layer, so the nonce, and with it
// the instance, changes even when the Pod and container names do not.
package instance

import (
	"bufio"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"golang.org/x/sys/unix"
)

// NonceName is the nonce file inside the instance directory.
const NonceName = "nonce"

// NonceLen is the nonce size.
const NonceLen = 32

var podUID = regexp.MustCompile(`^[0-9A-Za-z-]{1,128}$`)

// Compute returns the instance bytes.
func Compute(uid, container string, nonce []byte) [32]byte {
	h := sha256.New()
	h.Write([]byte(uid))
	h.Write([]byte{0})
	h.Write([]byte(container))
	h.Write([]byte{0})
	h.Write(nonce)
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out
}

// ReadPodUID reads the Pod UID from the Downward API file.
func ReadPodUID(podUIDFile string) (string, error) {
	b, err := os.ReadFile(podUIDFile)
	if err != nil {
		return "", fmt.Errorf("read Pod UID: %w", err)
	}
	if !podUID.Match(b) {
		return "", errors.New("malformed Pod UID")
	}
	return string(b), nil
}

// Load reads the Pod UID and nonce and computes the instance.
func Load(podUIDFile, container, dir string) ([32]byte, error) {
	var zero [32]byte
	uid, err := ReadPodUID(podUIDFile)
	if err != nil {
		return zero, err
	}
	nonce, err := readNonce(dir)
	if err != nil {
		return zero, err
	}
	return Compute(uid, container, nonce), nil
}

func readNonce(dir string) ([]byte, error) {
	dfd, err := unix.Open(dir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("open instance directory: %w", err)
	}
	defer unix.Close(dfd)
	fd, err := unix.Openat(dfd, NonceName, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("open nonce: %w", err)
	}
	f := os.NewFile(uintptr(fd), NonceName)
	defer f.Close()
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return nil, err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG || st.Size != NonceLen {
		return nil, errors.New("nonce is not a 32-byte regular file")
	}
	nonce := make([]byte, NonceLen)
	if _, err := io.ReadFull(f, nonce); err != nil {
		return nil, fmt.Errorf("read nonce: %w", err)
	}
	return nonce, nil
}

// Create makes the instance directory (0700) and nonce (0400) by exclusive
// creation. It refuses a directory that already exists and a path at or
// below a mount point other than the root, which would survive a container
// restart.
func Create(dir string) error {
	if err := checkMounts(dir); err != nil {
		return err
	}
	if err := unix.Mkdir(dir, 0o700); err != nil {
		if err == unix.EEXIST {
			return fmt.Errorf("instance directory already exists")
		}
		return fmt.Errorf("create instance directory: %w", err)
	}
	dfd, err := unix.Open(dir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return fmt.Errorf("open instance directory: %w", err)
	}
	defer unix.Close(dfd)
	if err := unix.Fchmod(dfd, 0o700); err != nil {
		return err
	}
	nonce := make([]byte, NonceLen)
	for got := 0; got < NonceLen; {
		n, err := unix.Getrandom(nonce[got:], 0)
		if err == unix.EINTR {
			continue
		}
		if err != nil {
			return fmt.Errorf("getrandom: %w", err)
		}
		got += n
	}
	fd, err := unix.Openat(dfd, NonceName, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o400)
	if err != nil {
		return fmt.Errorf("create nonce: %w", err)
	}
	f := os.NewFile(uintptr(fd), NonceName)
	if _, err := f.Write(nonce); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return unix.Fsync(dfd)
}

// checkMounts refuses dir when it or an ancestor other than "/" is a mount
// point. Symbolic links in the ancestors are resolved first, because mkdir
// follows them.
func checkMounts(dir string) error {
	parent, err := filepath.EvalSymlinks(filepath.Dir(dir))
	if err != nil {
		return fmt.Errorf("resolve the instance directory: %w", err)
	}
	dir = filepath.Join(parent, filepath.Base(dir))
	f, err := os.Open("/proc/self/mountinfo")
	if err != nil {
		return fmt.Errorf("read mountinfo: %w", err)
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 64<<10), 1<<20)
	for sc.Scan() {
		fields := strings.Fields(sc.Text())
		if len(fields) < 5 {
			continue
		}
		mp := unescape(fields[4])
		if mp == "/" {
			continue
		}
		if dir == mp || strings.HasPrefix(dir, mp+"/") {
			return fmt.Errorf("instance directory is on a mounted volume")
		}
	}
	return sc.Err()
}

// unescape decodes the octal escapes mountinfo uses for spaces and the like.
func unescape(s string) string {
	if !strings.Contains(s, `\`) {
		return s
	}
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+3 < len(s) && isOctal(s[i+1]) && isOctal(s[i+2]) && isOctal(s[i+3]) {
			b.WriteByte((s[i+1]-'0')<<6 | (s[i+2]-'0')<<3 | (s[i+3] - '0'))
			i += 3
			continue
		}
		b.WriteByte(s[i])
	}
	return b.String()
}

func isOctal(c byte) bool { return c >= '0' && c <= '7' }
