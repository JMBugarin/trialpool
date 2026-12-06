//go:build linux

package itest

import (
	"bytes"
	"crypto/rand"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/JMBugarin/trialpool/launcher/internal/proto"
)

func scratch(t *testing.T) string {
	t.Helper()
	d, err := os.MkdirTemp(workDir, "files-")
	if err != nil {
		t.Fatal(err)
	}
	os.Chmod(d, 0o755)
	return d
}

func TestReadOK(t *testing.T) {
	d := scratch(t)
	want := make([]byte, 3<<20+17)
	rand.Read(want)
	os.WriteFile(filepath.Join(d, "f.bin"), want, 0o644)
	// Relative PATH resolves against WORKDIR.
	o := run(t, proto.ModeRead, spec{workdir: d, path: "f.bin", limit: ptr(uint64(len(want)))}, runOpts{})
	wantStatus(t, o, proto.StatusOK)
	if !o.started || !bytes.Equal(o.data.Bytes(), want) {
		t.Fatalf("read %d bytes, want %d", o.data.Len(), len(want))
	}
	if o.res.Effects != proto.EffectsPossible || o.res.ExitCode != nil || o.res.Probe != nil {
		t.Fatalf("result %s", describe(o.res))
	}
}

func TestReadEmpty(t *testing.T) {
	d := scratch(t)
	os.WriteFile(filepath.Join(d, "empty"), nil, 0o644)
	o := run(t, proto.ModeRead, spec{path: filepath.Join(d, "empty"), limit: ptr(uint64(0))}, runOpts{})
	wantStatus(t, o, proto.StatusOK)
	if o.data.Len() != 0 {
		t.Fatalf("data %q", o.data.String())
	}
}

func TestReadTooLarge(t *testing.T) {
	d := scratch(t)
	os.WriteFile(filepath.Join(d, "big"), make([]byte, 100), 0o644)
	o := run(t, proto.ModeRead, spec{path: filepath.Join(d, "big"), limit: ptr(uint64(99))}, runOpts{})
	wantError(t, o, proto.KindTooLarge, 0, "")
	if o.started {
		t.Fatal("a size-classified file started streaming")
	}
	// A device has no size; the LIMIT+1 probe catches it while streaming.
	o = run(t, proto.ModeRead, spec{path: "/dev/zero", limit: ptr(uint64(100))}, runOpts{})
	wantError(t, o, proto.KindTooLarge, 0, "")
	if o.data.Len() > 100 {
		t.Fatalf("sent %d bytes past LIMIT", o.data.Len())
	}
}

func TestReadErrors(t *testing.T) {
	d := scratch(t)
	o := run(t, proto.ModeRead, spec{path: d, limit: ptr(uint64(10))}, runOpts{})
	wantError(t, o, proto.KindIsDir, 0, proto.EffectsNone)
	o = run(t, proto.ModeRead, spec{path: filepath.Join(d, "missing"), limit: ptr(uint64(10))}, runOpts{})
	wantError(t, o, proto.KindFile, int(syscall.ENOENT), proto.EffectsNone)
	o = run(t, proto.ModeRead, spec{path: "/etc/passwd/x", limit: ptr(uint64(10))}, runOpts{})
	wantError(t, o, proto.KindFile, int(syscall.ENOTDIR), proto.EffectsNone)
	os.WriteFile(filepath.Join(d, "secret"), []byte("s"), 0o600)
	o = run(t, proto.ModeRead, spec{path: filepath.Join(d, "secret"), limit: ptr(uint64(10))}, runOpts{user: "nobody"})
	wantError(t, o, proto.KindFile, int(syscall.EACCES), proto.EffectsNone)
}

func TestReadFIFODeadline(t *testing.T) {
	d := scratch(t)
	fifo := filepath.Join(d, "fifo")
	if err := syscall.Mkfifo(fifo, 0o644); err != nil {
		t.Fatal(err)
	}
	// Hold a writer open so the reader's open succeeds and its read stalls.
	w, err := os.OpenFile(fifo, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	// Stage 1 itself is a multi-threaded Go process here.
	eachBuild(t, func(t *testing.T, so serveOpts) {
		o := run(t, proto.ModeRead, spec{path: fifo, limit: ptr(uint64(10)), budgetMS: 1000}, runOpts{serve: so})
		wantStatus(t, o, proto.StatusTimeout)
		wantVerified(t, o)
	})
}

func TestWriteOK(t *testing.T) {
	d := scratch(t)
	want := make([]byte, 5<<20+3)
	rand.Read(want)
	o := run(t, proto.ModeWrite, spec{workdir: d, path: "a/b/c.bin"}, runOpts{stdin: want})
	wantStatus(t, o, proto.StatusOK)
	if o.res.Effects != proto.EffectsPossible || !o.started {
		t.Fatalf("result %s", describe(o.res))
	}
	got, err := os.ReadFile(filepath.Join(d, "a/b/c.bin"))
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("file: %v, %d bytes", err, len(got))
	}
	for p, mode := range map[string]os.FileMode{"a": 0o755 | os.ModeDir, "a/b": 0o755 | os.ModeDir, "a/b/c.bin": 0o644} {
		st, err := os.Stat(filepath.Join(d, p))
		if err != nil || st.Mode() != mode {
			t.Fatalf("%s: mode %v, want %v (%v)", p, st.Mode(), mode, err)
		}
	}
	// Truncates an existing file; empty content is a valid write.
	o = run(t, proto.ModeWrite, spec{workdir: d, path: "a/b/c.bin"}, runOpts{})
	wantStatus(t, o, proto.StatusOK)
	if st, _ := os.Stat(filepath.Join(d, "a/b/c.bin")); st.Size() != 0 {
		t.Fatalf("size %d after empty write", st.Size())
	}
}

func TestWriteAsUser(t *testing.T) {
	d := scratch(t)
	os.Chown(d, 1001, 1001)
	o := run(t, proto.ModeWrite, spec{path: filepath.Join(d, "x/owned")}, runOpts{user: "tpuser", stdin: []byte("hi")})
	wantStatus(t, o, proto.StatusOK)
	var st syscall.Stat_t
	if err := syscall.Stat(filepath.Join(d, "x/owned"), &st); err != nil || st.Uid != 1001 || st.Gid != 1001 {
		t.Fatalf("owner %d:%d (%v)", st.Uid, st.Gid, err)
	}
}

func TestWriteErrors(t *testing.T) {
	d := scratch(t)
	o := run(t, proto.ModeWrite, spec{path: d}, runOpts{stdin: []byte("x")})
	if o.res.Status != proto.StatusError || !(o.res.Error.Kind == proto.KindIsDir ||
		(o.res.Error.Kind == proto.KindFile && o.res.Error.Errno != nil && *o.res.Error.Errno == int(syscall.EISDIR))) {
		t.Fatalf("result %s", describe(o.res))
	}
	o = run(t, proto.ModeWrite, spec{path: "/root/denied"}, runOpts{user: "nobody", stdin: []byte("x")})
	wantError(t, o, proto.KindFile, int(syscall.EACCES), "")
	if _, err := os.Stat("/root/denied"); err == nil {
		t.Fatal("file created")
	}
	o = run(t, proto.ModeWrite, spec{path: "/etc/passwd/x"}, runOpts{stdin: []byte("x")})
	wantError(t, o, proto.KindFile, int(syscall.ENOTDIR), "")
	fifo := filepath.Join(d, "fifo")
	syscall.Mkfifo(fifo, 0o644)
	o = run(t, proto.ModeWrite, spec{path: fifo}, runOpts{stdin: []byte("x")})
	wantError(t, o, proto.KindFile, int(syscall.ENXIO), "")
}

func TestWriteCancel(t *testing.T) {
	d := scratch(t)
	o := run(t, proto.ModeWrite, spec{path: filepath.Join(d, "partial")}, runOpts{
		noEnd: true,
		during: func(h *host, _ uint32) {
			h.sendData([]byte("partial"), 4)
			h.send(proto.FrameCancel, nil)
		},
	})
	wantStatus(t, o, proto.StatusCancelled)
	wantVerified(t, o)
	if o.res.Effects != proto.EffectsPossible {
		t.Fatalf("result %s", describe(o.res))
	}
}

func TestWriteDeadline(t *testing.T) {
	d := scratch(t)
	o := run(t, proto.ModeWrite, spec{path: filepath.Join(d, "slow"), budgetMS: 800}, runOpts{noEnd: true})
	wantStatus(t, o, proto.StatusTimeout)
	wantVerified(t, o)
}

// TestFileWorkerLoss kills the file worker as soon as it starts. The lost
// worker is the launcher's failure, reported at once with containment, never
// the file deadline.
func TestFileWorkerLoss(t *testing.T) {
	d := scratch(t)
	fifo := filepath.Join(d, "fifo")
	if err := syscall.Mkfifo(fifo, 0o666); err != nil {
		t.Fatal(err)
	}
	// Hold both ends so the worker's open succeeds and its I/O stalls.
	peer, err := os.OpenFile(fifo, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	kill := func(_ *host, pid uint32) {
		if err := syscall.Kill(int(pid), syscall.SIGKILL); err != nil {
			t.Error(err)
		}
	}
	eachBuild(t, func(t *testing.T, so serveOpts) {
		for _, mode := range []byte{proto.ModeRead, proto.ModeWrite} {
			s := spec{path: fifo, budgetMS: 20000}
			if mode == proto.ModeRead {
				s.limit = ptr(uint64(32))
			}
			o := run(t, mode, s, runOpts{serve: so, noEnd: true, during: kill})
			wantError(t, o, proto.KindInternal, 0, proto.EffectsPossible)
			wantVerified(t, o)
			if o.elapsed > 5*time.Second {
				t.Fatalf("mode %d: loss reported after %v", mode, o.elapsed)
			}
		}
	})
}
