package proto

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"strings"
	"testing"
	"testing/iotest"
)

func TestReaderSplitsAndBoundaries(t *testing.T) {
	var stream []byte
	stream = AppendFrame(stream, FrameBind, []byte{0, 1})
	stream = AppendFrame(stream, FrameData, []byte("abc"))
	stream = AppendFrame(stream, FrameEnd, nil)
	r := NewHostReader(iotest.OneByteReader(bytes.NewReader(stream)))
	for _, want := range []Frame{{FrameBind, []byte{0, 1}}, {FrameData, []byte("abc")}, {FrameEnd, []byte{}}} {
		f, err := r.Next()
		if err != nil || f.Type != want.Type || !bytes.Equal(f.Payload, want.Payload) {
			t.Fatalf("got %v %v, want %v", f, err, want)
		}
	}
	if _, err := r.Next(); err != io.EOF {
		t.Fatalf("at boundary: %v", err)
	}
	for cut := 1; cut < len(stream); cut++ {
		r := NewHostReader(bytes.NewReader(stream[:cut]))
		var err error
		for err == nil {
			_, err = r.Next()
		}
		boundary := cut == 7 || cut == 7+8
		if boundary && err != io.EOF || !boundary && !errors.Is(err, ErrTruncated) {
			t.Fatalf("cut %d: %v", cut, err)
		}
		if errors.Is(err, ErrTruncated) && !errors.Is(err, ErrMalformed) {
			t.Fatal("ErrTruncated must be malformed")
		}
	}
}

// failingReader errors if the reader tries to read a payload it should
// have rejected by length.
type headerOnly struct{ b []byte }

func (h *headerOnly) Read(p []byte) (int, error) {
	if len(h.b) == 0 {
		return 0, errors.New("payload read after a bad length")
	}
	n := copy(p, h.b)
	h.b = h.b[n:]
	return n, nil
}

func TestReaderLengths(t *testing.T) {
	bad := []struct {
		host bool
		typ  byte
		n    uint32
	}{
		{true, FrameData, 0}, {true, FrameData, MaxData + 1}, {true, FrameEnd, 1}, {true, FrameCancel, 1},
		{true, FrameBind, MaxBind + 1}, {true, FrameHeader, MaxHeader + 1}, {true, FrameResize, 3},
		{true, FrameOut, 1}, {true, 0x00, 0}, {true, 0x07, 0},
		{false, FrameHello, 33}, {false, FrameStarted, 0}, {false, FrameCredit, 5}, {false, FrameOut, 0},
		{false, FrameErr, MaxData + 1}, {false, FrameFileData, 0}, {false, FrameReady, 1},
		{false, FrameResult, 0}, {false, FrameResult, MaxResult + 1}, {false, FrameData, 1},
		{false, 0xFFFF & 0xFF, 1<<32 - 1},
	}
	for _, c := range bad {
		var h [5]byte
		h[0] = c.typ
		binary.BigEndian.PutUint32(h[1:], c.n)
		var r *Reader
		if c.host {
			r = NewHostReader(&headerOnly{h[:]})
		} else {
			r = NewLauncherReader(&headerOnly{h[:]})
		}
		if _, err := r.Next(); !errors.Is(err, ErrMalformed) {
			t.Errorf("type 0x%02x length %d host=%v: %v", c.typ, c.n, c.host, err)
		}
	}
	good := []struct {
		host bool
		typ  byte
		n    int
	}{
		{true, FrameData, 1}, {true, FrameData, MaxData}, {true, FrameHeader, 0}, {true, FrameResize, 4},
		{true, FrameBind, MaxBind}, {false, FrameHello, HelloLen}, {false, FrameStarted, 4},
		{false, FrameCredit, 4}, {false, FrameReady, 0}, {false, FrameResult, MaxResult},
	}
	for _, c := range good {
		stream := Encode(c.typ, make([]byte, c.n))
		r := NewLauncherReader(bytes.NewReader(stream))
		if c.host {
			r = NewHostReader(bytes.NewReader(stream))
		}
		if f, err := r.Next(); err != nil || len(f.Payload) != c.n {
			t.Errorf("type 0x%02x length %d: %v", c.typ, c.n, err)
		}
	}
}

func TestHelloAndWinSize(t *testing.T) {
	var inst [InstanceLen]byte
	inst[0], inst[31] = 1, 2
	got, err := ParseHello(Hello(inst))
	if err != nil || got != inst {
		t.Fatal(err)
	}
	b := Hello(inst)
	b[1] = 2
	if _, err := ParseHello(b); err == nil {
		t.Fatal("accepted version 2")
	}
	if w, err := ParseWinSize(WinSize{80, 24}.Bytes()); err != nil || w != (WinSize{80, 24}) {
		t.Fatal(w, err)
	}
	for _, w := range []WinSize{{0, 24}, {80, 0}} {
		if _, err := ParseWinSize(w.Bytes()); err == nil {
			t.Fatalf("accepted %v", w)
		}
	}
}

var inst32 = bytes.Repeat([]byte{7}, 32)

func TestParseBind(t *testing.T) {
	ok := NewBuilder().U8(TagMode, ModeWrite).Str(TagUser, "app").Raw(TagInstance, inst32).U8(TagNoNewPrivs, 1).Bytes()
	b, err := ParseBind(ok)
	if err != nil || b.Mode != ModeWrite || string(b.User) != "app" || !b.NoNewPrivs || b.Instance[0] != 7 {
		t.Fatalf("%+v %v", b, err)
	}
	b, err = ParseBind(NewBuilder().U8(TagNoNewPrivs, 0).Raw(TagInstance, inst32).U8(TagMode, ModeProbe).Bytes())
	if err != nil || b.User != nil || b.NoNewPrivs {
		t.Fatalf("%+v %v", b, err)
	}
	cases := []struct {
		name string
		p    []byte
		mode byte
	}{
		{"empty", nil, 0},
		{"version", []byte{0, 2}, 0},
		{"trailing", append(NewBuilder().U8(TagMode, 1).Raw(TagInstance, inst32).U8(TagNoNewPrivs, 0).Bytes(), 9), 0},
		{"no-mode", NewBuilder().Raw(TagInstance, inst32).U8(TagNoNewPrivs, 0).Bytes(), 0},
		{"bad-mode", NewBuilder().U8(TagMode, 6).Raw(TagInstance, inst32).U8(TagNoNewPrivs, 0).Bytes(), 0},
		{"no-instance", NewBuilder().U8(TagMode, 1).U8(TagNoNewPrivs, 0).Bytes(), ModeExec},
		{"short-instance", NewBuilder().U8(TagMode, 1).Raw(TagInstance, inst32[:31]).U8(TagNoNewPrivs, 0).Bytes(), ModeExec},
		{"no-nnp", NewBuilder().U8(TagMode, 2).Raw(TagInstance, inst32).Bytes(), ModeRead},
		{"nnp-2", NewBuilder().U8(TagMode, 2).Raw(TagInstance, inst32).U8(TagNoNewPrivs, 2).Bytes(), ModeRead},
		{"empty-user", NewBuilder().U8(TagMode, 1).Str(TagUser, "").Raw(TagInstance, inst32).U8(TagNoNewPrivs, 0).Bytes(), ModeExec},
		{"nul-user", NewBuilder().U8(TagMode, 1).Str(TagUser, "a\x00b").Raw(TagInstance, inst32).U8(TagNoNewPrivs, 0).Bytes(), ModeExec},
		{"dup-mode", NewBuilder().U8(TagMode, 1).U8(TagMode, 1).Raw(TagInstance, inst32).U8(TagNoNewPrivs, 0).Bytes(), ModeExec},
		{"header-field", NewBuilder().U8(TagMode, 1).Raw(TagInstance, inst32).U8(TagNoNewPrivs, 0).Str(TagWorkdir, "/").Bytes(), ModeExec},
		{"overlong-field", append(NewBuilder().U8(TagMode, 1).Bytes(), TagUser, 0, 0, 0, 9, 'a'), 0},
		{"oversize", append(NewBuilder().U8(TagMode, 1).Raw(TagInstance, inst32).U8(TagNoNewPrivs, 0).Bytes(), make([]byte, MaxBind)...), 0},
	}
	for _, c := range cases {
		_, err := ParseBind(c.p)
		var be *BindError
		if !errors.As(err, &be) || !errors.Is(err, ErrMalformed) || be.Mode != c.mode {
			t.Errorf("%s: %v (mode %v)", c.name, err, be)
		}
	}
}

func hdr() *Builder { return NewBuilder().Str(TagWorkdir, "/w").U64(TagBudgetMS, 1000) }

func TestParseHeader(t *testing.T) {
	h, err := ParseHeader(ModeExec, hdr().Str(TagArgv, "sh").Str(TagArgv, "").Str(TagArgv, "-c").
		Str(TagEnv, "A=1").Str(TagEnv, "B=").Str(TagEnv, "C=x=y").Str(TagCwd, "rel").U64(TagTimeoutMS, 999).Bytes())
	if err != nil || len(h.Argv) != 3 || string(h.Argv[1]) != "" || len(h.Env) != 3 || string(h.Cwd) != "rel" || h.TimeoutMS != 999 {
		t.Fatalf("%+v %v", h, err)
	}
	if h, err := ParseHeader(ModeRead, hdr().Str(TagPath, "f").U64(TagLimit, 0).Bytes()); err != nil || h.Limit != 0 {
		t.Fatal(err)
	}
	if _, err := ParseHeader(ModeRead, hdr().Str(TagPath, "f").U64(TagLimit, MaxLimit).Bytes()); err != nil {
		t.Fatal(err)
	}
	if _, err := ParseHeader(ModeConnect, hdr().Str(TagArgv, "/bin/sh").Raw(TagWinSize, WinSize{80, 24}.Bytes()).Bytes()); err != nil {
		t.Fatal(err)
	}
	if _, err := ParseHeader(ModeProbe, hdr().Bytes()); err != nil {
		t.Fatal(err)
	}
	if _, err := ParseHeader(ModeExec, hdr().U64(TagBudgetMS, 0).Str(TagArgv, "x").Bytes()); err == nil {
		t.Fatal("duplicate budget accepted")
	}
	bad := map[string]struct {
		mode byte
		b    *Builder
	}{
		"exec-no-argv":         {ModeExec, hdr()},
		"exec-empty-argv0":     {ModeExec, hdr().Str(TagArgv, "")},
		"exec-nul-argv":        {ModeExec, hdr().Str(TagArgv, "a\x00")},
		"exec-no-workdir":      {ModeExec, NewBuilder().U64(TagBudgetMS, 1000).Str(TagArgv, "x")},
		"exec-rel-workdir":     {ModeExec, NewBuilder().Str(TagWorkdir, "w").U64(TagBudgetMS, 1000).Str(TagArgv, "x")},
		"exec-no-budget":       {ModeExec, NewBuilder().Str(TagWorkdir, "/").Str(TagArgv, "x")},
		"exec-zero-budget":     {ModeExec, NewBuilder().Str(TagWorkdir, "/").U64(TagBudgetMS, 0).Str(TagArgv, "x")},
		"exec-huge-budget":     {ModeExec, NewBuilder().Str(TagWorkdir, "/").U64(TagBudgetMS, MaxDurationMS+1).Str(TagArgv, "x")},
		"exec-timeout-eq":      {ModeExec, hdr().Str(TagArgv, "x").U64(TagTimeoutMS, 1000)},
		"exec-timeout-zero":    {ModeExec, hdr().Str(TagArgv, "x").U64(TagTimeoutMS, 0)},
		"exec-timeout-short":   {ModeExec, hdr().Str(TagArgv, "x").Raw(TagTimeoutMS, []byte{1})},
		"exec-empty-cwd":       {ModeExec, hdr().Str(TagArgv, "x").Str(TagCwd, "")},
		"exec-env-noeq":        {ModeExec, hdr().Str(TagArgv, "x").Str(TagEnv, "A")},
		"exec-env-noname":      {ModeExec, hdr().Str(TagArgv, "x").Str(TagEnv, "=v")},
		"exec-env-dup":         {ModeExec, hdr().Str(TagArgv, "x").Str(TagEnv, "A=1").Str(TagEnv, "A=2")},
		"exec-env-nul":         {ModeExec, hdr().Str(TagArgv, "x").Str(TagEnv, "A=\x00")},
		"exec-path":            {ModeExec, hdr().Str(TagArgv, "x").Str(TagPath, "f")},
		"exec-winsize":         {ModeExec, hdr().Str(TagArgv, "x").Raw(TagWinSize, WinSize{1, 1}.Bytes())},
		"exec-bind-field":      {ModeExec, hdr().Str(TagArgv, "x").U8(TagMode, 1)},
		"exec-unknown-tag":     {ModeExec, hdr().Str(TagArgv, "x").Raw(0x0E, nil)},
		"read-no-limit":        {ModeRead, hdr().Str(TagPath, "f")},
		"read-limit-max":       {ModeRead, hdr().Str(TagPath, "f").U64(TagLimit, MaxLimit+1)},
		"read-no-path":         {ModeRead, hdr().U64(TagLimit, 1)},
		"read-argv":            {ModeRead, hdr().Str(TagPath, "f").U64(TagLimit, 1).Str(TagArgv, "x")},
		"write-limit":          {ModeWrite, hdr().Str(TagPath, "f").U64(TagLimit, 1)},
		"write-nul-path":       {ModeWrite, hdr().Str(TagPath, "a\x00")},
		"probe-argv":           {ModeProbe, hdr().Str(TagArgv, "x")},
		"probe-timeout":        {ModeProbe, hdr().U64(TagTimeoutMS, 1)},
		"connect-rel-argv0":    {ModeConnect, hdr().Str(TagArgv, "sh").Raw(TagWinSize, WinSize{1, 1}.Bytes())},
		"connect-no-winsize":   {ModeConnect, hdr().Str(TagArgv, "/bin/sh")},
		"connect-zero-winsize": {ModeConnect, hdr().Str(TagArgv, "/bin/sh").Raw(TagWinSize, []byte{0, 0, 0, 1})},
		"connect-cwd":          {ModeConnect, hdr().Str(TagArgv, "/bin/sh").Raw(TagWinSize, WinSize{1, 1}.Bytes()).Str(TagCwd, "/")},
		"connect-timeout":      {ModeConnect, hdr().Str(TagArgv, "/bin/sh").Raw(TagWinSize, WinSize{1, 1}.Bytes()).U64(TagTimeoutMS, 1)},
	}
	for name, c := range bad {
		if _, err := ParseHeader(c.mode, c.b.Bytes()); !errors.Is(err, ErrMalformed) {
			t.Errorf("%s: %v", name, err)
		}
	}
	trailing := append(hdr().Str(TagArgv, "x").Bytes(), 1, 2)
	if _, err := ParseHeader(ModeExec, trailing); err == nil {
		t.Error("trailing bytes accepted")
	}
}

func TestParseHeaderCounts(t *testing.T) {
	b := hdr()
	for i := 0; i < MaxArgv; i++ {
		b.Str(TagArgv, "a")
	}
	if _, err := ParseHeader(ModeExec, b.Bytes()); err != nil {
		t.Fatal(err)
	}
	if _, err := ParseHeader(ModeExec, b.Str(TagArgv, "a").Bytes()); err == nil {
		t.Fatal("argv limit")
	}
	b = hdr().Str(TagArgv, "x")
	for i := 0; i < MaxEnv; i++ {
		b.Str(TagEnv, "V"+strings.Repeat("x", i%7)+string(rune('a'+i%26))+itoa(i)+"=")
	}
	if _, err := ParseHeader(ModeExec, b.Bytes()); err != nil {
		t.Fatal(err)
	}
	if _, err := ParseHeader(ModeExec, b.Str(TagEnv, "LAST=1").Bytes()); err == nil {
		t.Fatal("env limit")
	}
}

func itoa(i int) string {
	if i == 0 {
		return "0"
	}
	var b []byte
	for ; i > 0; i /= 10 {
		b = append([]byte{byte('0' + i%10)}, b...)
	}
	return string(b)
}

func op(s string) *string { return &s }

func TestResultValidate(t *testing.T) {
	good := []Result{
		{V: 1, Op: op("exec"), Status: StatusExited, ExitCode: Ptr(0), Effects: EffectsPossible},
		{V: 1, Op: op("connect"), Status: StatusSignaled, Signal: Ptr(9), Effects: EffectsPossible},
		{V: 1, Op: op("exec"), Status: StatusTimeout, Effects: EffectsPossible, Cleanup: &Cleanup{Verified: true, Survivors: Ptr(0)}},
		{V: 1, Op: nil, Status: StatusCancelled, Effects: EffectsNone, Cleanup: &Cleanup{Verified: true, Survivors: Ptr(0)}},
		{V: 1, Op: op("write"), Status: StatusError, Effects: EffectsPossible, Error: &ErrorInfo{Kind: KindProtocol},
			Cleanup: &Cleanup{Verified: false, Survivors: nil}},
		{V: 1, Op: nil, Status: StatusError, Effects: EffectsNone, Error: &ErrorInfo{Kind: KindBadHeader}},
		{V: 1, Op: op("read"), Status: StatusError, Effects: EffectsNone, Error: &ErrorInfo{Kind: KindFile, Errno: Ptr(2), Syscall: op("openat")}},
		{V: 1, Op: op("probe"), Status: StatusOK, Effects: EffectsNone, Probe: &Probe{Groups: []uint32{0, 5}, Arch: "arm64", Release: "6.1"}},
	}
	for i, r := range good {
		b, err := r.Encode()
		if err != nil {
			t.Fatalf("good %d: %v", i, err)
		}
		back, err := DecodeResult(b)
		if err != nil {
			t.Fatalf("good %d decode: %v (%s)", i, err, b)
		}
		b2, _ := back.Encode()
		if !bytes.Equal(b, b2) {
			t.Fatalf("round trip %s != %s", b, b2)
		}
	}
	bad := []Result{
		{V: 2, Op: op("exec"), Status: StatusExited, ExitCode: Ptr(0), Effects: EffectsPossible},
		{V: 1, Op: op("exec"), Status: StatusExited, Effects: EffectsPossible},
		{V: 1, Op: op("exec"), Status: StatusExited, ExitCode: Ptr(256), Effects: EffectsPossible},
		{V: 1, Op: op("read"), Status: StatusExited, ExitCode: Ptr(0), Effects: EffectsPossible},
		{V: 1, Op: op("exec"), Status: StatusOK, Effects: EffectsPossible},
		{V: 1, Op: op("probe"), Status: StatusTimeout, Effects: EffectsNone, Cleanup: &Cleanup{Verified: true, Survivors: Ptr(0)}},
		{V: 1, Op: op("exec"), Status: StatusTimeout, Effects: EffectsPossible},
		{V: 1, Op: op("exec"), Status: StatusTimeout, Effects: EffectsPossible, Cleanup: &Cleanup{Verified: true, Survivors: Ptr(1)}},
		{V: 1, Op: op("exec"), Status: StatusTimeout, Effects: EffectsPossible, Cleanup: &Cleanup{Verified: true}},
		{V: 1, Op: op("exec"), Status: StatusError, Effects: EffectsPossible},
		{V: 1, Op: op("exec"), Status: StatusError, Effects: EffectsPossible, Error: &ErrorInfo{Kind: "bogus"}},
		{V: 1, Op: op("exec"), Status: StatusError, Effects: EffectsPossible, Error: &ErrorInfo{Kind: KindExec, Errno: Ptr(0)}},
		{V: 1, Op: op("exec"), Status: StatusError, Effects: EffectsPossible, Error: &ErrorInfo{Kind: KindExec, Syscall: op("Exec ve")}},
		{V: 1, Op: op("exec"), Status: StatusSignaled, Signal: Ptr(0), Effects: EffectsPossible},
		{V: 1, Op: op("probe"), Status: StatusOK, Effects: EffectsPossible, Probe: &Probe{Groups: []uint32{}, Arch: "amd64"}},
		{V: 1, Op: op("probe"), Status: StatusOK, Effects: EffectsNone},
		{V: 1, Op: op("probe"), Status: StatusOK, Effects: EffectsNone, Probe: &Probe{Groups: []uint32{2, 1}, Arch: "amd64"}},
		{V: 1, Op: op("probe"), Status: StatusOK, Effects: EffectsNone, Probe: &Probe{Groups: []uint32{1, 1}, Arch: "amd64"}},
		{V: 1, Op: op("probe"), Status: StatusOK, Effects: EffectsNone, Probe: &Probe{Arch: "amd64"}},
		{V: 1, Op: op("probe"), Status: StatusOK, Effects: EffectsNone, Probe: &Probe{Groups: []uint32{}, Arch: "386"}},
		{V: 1, Op: op("read"), Status: StatusOK, Effects: "maybe"},
		{V: 1, Op: op("shell"), Status: StatusCancelled, Effects: EffectsNone, Cleanup: &Cleanup{Verified: true, Survivors: Ptr(0)}},
		{V: 1, Op: op("exec"), Status: "done", Effects: EffectsNone},
	}
	for i, r := range bad {
		if err := r.Validate(); err == nil {
			t.Errorf("bad %d accepted", i)
		}
	}
}

func TestDecodeResultStrict(t *testing.T) {
	ok := `{"v":1,"op":"exec","status":"exited","exit_code":0,"signal":null,"effects":"possible","error":null,"cleanup":null,"probe":null}`
	if _, err := DecodeResult([]byte(ok)); err != nil {
		t.Fatal(err)
	}
	bad := []string{
		`{"v":1,"op":"exec","status":"exited","exit_code":0,"signal":null,"effects":"possible","error":null,"cleanup":null}`,
		`{"v":1,"op":"exec","status":"exited","exit_code":0,"signal":null,"effects":"possible","error":null,"cleanup":null,"probe":null,"x":1}`,
		`{"v":1,"v":1,"op":"exec","status":"exited","exit_code":0,"signal":null,"effects":"possible","error":null,"cleanup":null,"probe":null}`,
		`{"v":"1","op":"exec","status":"exited","exit_code":0,"signal":null,"effects":"possible","error":null,"cleanup":null,"probe":null}`,
		`{"v":1,"op":"exec","status":"exited","exit_code":0.5,"signal":null,"effects":"possible","error":null,"cleanup":null,"probe":null}`,
		`{"v":1,"op":"exec","status":"exited","exit_code":0,"signal":null,"effects":"possible","error":null,"cleanup":null,"probe":null} {}`,
		`{"v":1,"op":"exec","status":"error","exit_code":null,"signal":null,"effects":"possible","error":{"kind":"exec","errno":8},"cleanup":null,"probe":null}`,
		`{"v":1,"op":"exec","status":"error","exit_code":null,"signal":null,"effects":"possible","error":{"kind":"exec","errno":8,"syscall":null,"x":0},"cleanup":null,"probe":null}`,
		`{"v":1,"op":"exec","status":"timeout","exit_code":null,"signal":null,"effects":"possible","error":null,"cleanup":{"verified":true},"probe":null}`,
		`[1]`,
		"{\"v\":1,\"op\":\"exec\xff\"}",
	}
	for i, s := range bad {
		if _, err := DecodeResult([]byte(s)); err == nil {
			t.Errorf("bad %d accepted: %s", i, s)
		}
	}
}
