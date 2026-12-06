//go:build linux

package sandboxd

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/JMBugarin/trialpool/launcher/internal/config"
	"github.com/JMBugarin/trialpool/launcher/internal/instance"
	"golang.org/x/sys/unix"
)

// DigestFlag is the sandboxd flag boot adds with the published digest.
const DigestFlag = "--auth-token-sha256="

// StartedName is the marker boot creates in the Pod-lifetime state
// directory before it starts sandboxd.
const StartedName = "sandboxd-started"

// maxSeedFile bounds what the init container reads from the Secret.
const maxSeedFile = 4096

// Main runs `launcher sandboxd-token --seed FILE --out FILE` in the trusted
// init container: it reads the deployment seed from the mounted Secret, the
// Pod UID from the Downward API file (TRIALPOOL_POD_UID_FILE) and the task
// container's name (TRIALPOOL_CONTAINER_NAME), and creates FILE holding only
// the token's digest, mode 0444, by exclusive creation.
func Main(args []string) int {
	fs := flag.NewFlagSet("sandboxd-token", flag.ContinueOnError)
	seedFile := fs.String("seed", "", "file holding the deployment seed (unpadded base64url)")
	out := fs.String("out", "", "file to create with the token's SHA-256 digest")
	fs.SetOutput(io.Discard)
	if err := fs.Parse(args); err != nil || fs.NArg() != 0 || *seedFile == "" || *out == "" {
		fmt.Fprintln(os.Stderr, "usage: launcher sandboxd-token --seed FILE --out FILE")
		return 2
	}
	if err := writeDigest(*seedFile, *out); err != nil {
		fmt.Fprintf(os.Stderr, "launcher sandboxd-token: %v\n", err)
		return 1
	}
	return 0
}

func writeDigest(seedFile, out string) error {
	cfg, err := config.FromEnv(true)
	if err != nil {
		return err
	}
	uid, err := instance.ReadPodUID(cfg.PodUIDFile)
	if err != nil {
		return err
	}
	raw, err := readSmall(seedFile, maxSeedFile)
	if err != nil {
		return fmt.Errorf("read the seed: %w", err)
	}
	seed, err := DecodeSeed(string(raw))
	if err != nil {
		return err
	}
	digest := Digest(Token(seed, uid, cfg.ContainerName))
	return createExclusive(out, []byte(digest), 0o444)
}

// ReadDigest reads a published digest for boot.
func ReadDigest(file string) (string, error) {
	raw, err := readSmall(file, 128)
	if err != nil {
		return "", fmt.Errorf("read the sandboxd token digest: %w", err)
	}
	if !ValidDigest(string(raw)) {
		return "", errors.New("the sandboxd token digest is not 64 lowercase hexadecimal characters")
	}
	return string(raw), nil
}

// MarkStarted creates the start marker in dir, which must be a directory
// that lives as long as the Pod. A marker already there means sandboxd was
// started before in this Pod, and boot must not start it again (10.1).
func MarkStarted(dir string) error {
	err := createExclusive(filepath.Join(dir, StartedName), nil, 0o400)
	if errors.Is(err, unix.EEXIST) {
		return errors.New("sandboxd was already started in this Pod")
	}
	return err
}

func createExclusive(name string, data []byte, mode uint32) error {
	fd, err := unix.Open(name, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, mode)
	if err != nil {
		return fmt.Errorf("create %s: %w", name, err)
	}
	f := os.NewFile(uintptr(fd), name)
	if _, err := f.Write(data); err != nil {
		f.Close()
		return fmt.Errorf("write %s: %w", name, err)
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return fmt.Errorf("sync %s: %w", name, err)
	}
	return f.Close()
}

func readSmall(name string, limit int64) ([]byte, error) {
	fd, err := unix.Open(name, unix.O_RDONLY|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	f := os.NewFile(uintptr(fd), name)
	defer f.Close()
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return nil, err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		return nil, errors.New("not a regular file")
	}
	b, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(b)) > limit {
		return nil, fmt.Errorf("larger than %d bytes", limit)
	}
	return b, nil
}
