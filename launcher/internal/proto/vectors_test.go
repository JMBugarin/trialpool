package proto

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"testing"
	"testing/iotest"
)

// The vectors are shared with the Python host (tests/unit/test_protocol.py).
const vectorsPath = "../../../tests/vectors/tpl1.json"

// bval is a byte value: a hex string, or {"repeat": hex, "count": n}.
type bval []byte

func (b *bval) UnmarshalJSON(p []byte) error {
	var s string
	if err := json.Unmarshal(p, &s); err == nil {
		v, err := hex.DecodeString(s)
		*b = v
		return err
	}
	var r struct {
		Repeat string `json:"repeat"`
		Count  int    `json:"count"`
	}
	if err := json.Unmarshal(p, &r); err != nil {
		return err
	}
	unit, err := hex.DecodeString(r.Repeat)
	if err != nil || len(unit) == 0 || r.Count <= 0 {
		return fmt.Errorf("bad repeat %s", p)
	}
	*b = bytes.Repeat(unit, r.Count)
	return nil
}

// expected is an exact encoding: a hex string, or {"sha256": hex, "len": n}.
type expected struct {
	exact []byte
	sum   string
	n     int
}

func (e *expected) UnmarshalJSON(p []byte) error {
	var s string
	if err := json.Unmarshal(p, &s); err == nil {
		e.exact, err = hex.DecodeString(s)
		return err
	}
	var h struct {
		SHA256 string `json:"sha256"`
		Len    int    `json:"len"`
	}
	if err := json.Unmarshal(p, &h); err != nil {
		return err
	}
	e.sum, e.n = h.SHA256, h.Len
	return nil
}

func (e *expected) matches(b []byte) bool {
	if e.exact != nil || e.sum == "" {
		return bytes.Equal(b, e.exact)
	}
	sum := sha256.Sum256(b)
	return len(b) == e.n && hex.EncodeToString(sum[:]) == e.sum
}

type headerFields struct {
	Workdir   *bval    `json:"workdir"`
	Cwd       *bval    `json:"cwd"`
	Path      *bval    `json:"path"`
	Argv      []bval   `json:"argv"`
	Env       []bval   `json:"env"`
	TimeoutMS *uint64  `json:"timeout_ms"`
	Limit     *uint64  `json:"limit"`
	BudgetMS  *uint64  `json:"budget_ms"`
	WinSize   []uint16 `json:"winsize"`
}

// build encodes the fields in tag order without validating them.
func (f headerFields) build() []byte {
	b := NewBuilder()
	for _, s := range []struct {
		tag byte
		v   *bval
	}{{TagWorkdir, f.Workdir}, {TagCwd, f.Cwd}, {TagPath, f.Path}} {
		if s.v != nil {
			b.Raw(s.tag, *s.v)
		}
	}
	for _, a := range f.Argv {
		b.Raw(TagArgv, a)
	}
	for _, e := range f.Env {
		b.Raw(TagEnv, e)
	}
	for _, s := range []struct {
		tag byte
		v   *uint64
	}{{TagTimeoutMS, f.TimeoutMS}, {TagLimit, f.Limit}, {TagBudgetMS, f.BudgetMS}} {
		if s.v != nil {
			b.U64(s.tag, *s.v)
		}
	}
	if f.WinSize != nil {
		b.Raw(TagWinSize, WinSize{Cols: f.WinSize[0], Rows: f.WinSize[1]}.Bytes())
	}
	return b.Bytes()
}

type bindVector struct {
	Name       string `json:"name"`
	Mode       byte   `json:"mode"`
	User       *bval  `json:"user"`
	NoNewPrivs bool   `json:"no_new_privs"`
	Instance   *bval  `json:"instance"`
	Hex        bval   `json:"hex"`
}

func (v bindVector) build(instance []byte) []byte {
	if v.Instance != nil {
		instance = *v.Instance
	}
	b := NewBuilder().U8(TagMode, v.Mode)
	if v.User != nil {
		b.Raw(TagUser, *v.User)
	}
	nnp := byte(0)
	if v.NoNewPrivs {
		nnp = 1
	}
	return b.Raw(TagInstance, instance).U8(TagNoNewPrivs, nnp).Bytes()
}

type vectorFile struct {
	Comment          string       `json:"comment"`
	Instance         bval         `json:"instance"`
	Bind             []bindVector `json:"bind"`
	BindRejectInputs []bindVector `json:"bind_reject_inputs"`
	BindRejectHex    []struct {
		Name string `json:"name"`
		Hex  bval   `json:"hex"`
	} `json:"bind_reject_hex"`
	Header []struct {
		Name   string       `json:"name"`
		Mode   byte         `json:"mode"`
		Fields headerFields `json:"fields"`
		Hex    expected     `json:"hex"`
	} `json:"header"`
	HeaderRejectInputs []struct {
		Name   string       `json:"name"`
		Mode   byte         `json:"mode"`
		Fields headerFields `json:"fields"`
	} `json:"header_reject_inputs"`
	HeaderRejectHex []struct {
		Name string `json:"name"`
		Mode byte   `json:"mode"`
		Hex  bval   `json:"hex"`
	} `json:"header_reject_hex"`
	LauncherStream []struct {
		Name   string `json:"name"`
		Hex    bval   `json:"hex"`
		Frames []struct {
			Type    byte `json:"type"`
			Payload bval `json:"payload"`
		} `json:"frames"`
	} `json:"launcher_stream"`
	LauncherStreamReject []struct {
		Name string `json:"name"`
		Hex  bval   `json:"hex"`
	} `json:"launcher_stream_reject"`
	Hello []struct {
		Name     string `json:"name"`
		Payload  bval   `json:"payload"`
		Instance bval   `json:"instance"`
	} `json:"hello"`
	HelloReject []struct {
		Name    string `json:"name"`
		Payload bval   `json:"payload"`
	} `json:"hello_reject"`
	Result []struct {
		Name      string  `json:"name"`
		JSON      string  `json:"json"`
		Canonical bool    `json:"canonical"`
		Release   *string `json:"release"`
	} `json:"result"`
	ResultReject []struct {
		Name string  `json:"name"`
		JSON *string `json:"json"`
		Hex  bval    `json:"hex"`
	} `json:"result_reject"`
}

func loadVectors(t *testing.T) vectorFile {
	t.Helper()
	b, err := os.ReadFile(vectorsPath)
	if err != nil {
		t.Fatalf("the shared vectors must be present: %v", err)
	}
	var v vectorFile
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&v); err != nil {
		t.Fatal(err)
	}
	if len(v.Bind) == 0 || len(v.Header) == 0 || len(v.Result) == 0 || len(v.ResultReject) == 0 {
		t.Fatal("vector file is missing sections")
	}
	return v
}

func TestVectorsBind(t *testing.T) {
	v := loadVectors(t)
	for _, c := range v.Bind {
		if got := c.build(v.Instance); !bytes.Equal(got, c.Hex) {
			t.Errorf("%s: built %x, want %x", c.Name, got, []byte(c.Hex))
		}
		b, err := ParseBind(c.Hex)
		if err != nil {
			t.Errorf("%s: %v", c.Name, err)
			continue
		}
		var user []byte
		if c.User != nil {
			user = *c.User
		}
		if b.Mode != c.Mode || !bytes.Equal(b.User, user) || (b.User == nil) != (c.User == nil) ||
			!bytes.Equal(b.Instance[:], v.Instance) || b.NoNewPrivs != c.NoNewPrivs {
			t.Errorf("%s: parsed %+v", c.Name, b)
		}
	}
	for _, c := range v.BindRejectInputs {
		if _, err := ParseBind(c.build(v.Instance)); err == nil {
			t.Errorf("%s: accepted", c.Name)
		}
	}
	for _, c := range v.BindRejectHex {
		if _, err := ParseBind(c.Hex); err == nil {
			t.Errorf("%s: accepted", c.Name)
		}
	}
}

func TestVectorsHeader(t *testing.T) {
	v := loadVectors(t)
	for _, c := range v.Header {
		f := c.Fields
		raw := f.build()
		if !c.Hex.matches(raw) {
			t.Errorf("%s: canonical build differs from the vector", c.Name)
			continue
		}
		h, err := ParseHeader(c.Mode, raw)
		if err != nil {
			t.Errorf("%s: %v", c.Name, err)
			continue
		}
		u64 := func(p *uint64) uint64 {
			if p == nil {
				return 0
			}
			return *p
		}
		opt := func(p *bval) []byte {
			if p == nil {
				return nil
			}
			return *p
		}
		same := bytes.Equal(h.Workdir, opt(f.Workdir)) && bytes.Equal(h.Cwd, opt(f.Cwd)) &&
			(h.Cwd == nil) == (f.Cwd == nil) && bytes.Equal(h.Path, opt(f.Path)) &&
			h.TimeoutMS == u64(f.TimeoutMS) && h.Limit == u64(f.Limit) && h.BudgetMS == u64(f.BudgetMS) &&
			len(h.Argv) == len(f.Argv) && len(h.Env) == len(f.Env)
		for i := range h.Argv {
			same = same && bytes.Equal(h.Argv[i], f.Argv[i])
		}
		for i := range h.Env {
			same = same && bytes.Equal(h.Env[i], f.Env[i])
		}
		if f.WinSize != nil {
			same = same && h.WinSize == WinSize{Cols: f.WinSize[0], Rows: f.WinSize[1]}
		}
		if !same {
			t.Errorf("%s: parsed fields differ", c.Name)
		}
	}
	for _, c := range v.HeaderRejectInputs {
		if _, err := ParseHeader(c.Mode, c.Fields.build()); err == nil {
			t.Errorf("%s: accepted", c.Name)
		}
	}
	for _, c := range v.HeaderRejectHex {
		if _, err := ParseHeader(c.Mode, c.Hex); err == nil {
			t.Errorf("%s: accepted", c.Name)
		}
	}
}

func TestVectorsLauncherStream(t *testing.T) {
	v := loadVectors(t)
	for _, c := range v.LauncherStream {
		for _, split := range []bool{false, true} {
			var src io.Reader = bytes.NewReader(c.Hex)
			if split {
				src = iotest.OneByteReader(src)
			}
			r := NewLauncherReader(src)
			for i, want := range c.Frames {
				f, err := r.Next()
				if err != nil || f.Type != want.Type || !bytes.Equal(f.Payload, want.Payload) {
					t.Fatalf("%s frame %d: %v %v", c.Name, i, f.Type, err)
				}
			}
			if _, err := r.Next(); err != io.EOF {
				t.Fatalf("%s: end %v", c.Name, err)
			}
		}
	}
	for _, c := range v.LauncherStreamReject {
		r := NewLauncherReader(bytes.NewReader(c.Hex))
		var err error
		for err == nil {
			_, err = r.Next()
		}
		if !errors.Is(err, ErrMalformed) {
			t.Errorf("%s: %v", c.Name, err)
		}
	}
	for _, c := range v.Hello {
		inst, err := ParseHello(c.Payload)
		if err != nil || !bytes.Equal(inst[:], c.Instance) {
			t.Errorf("%s: %x %v", c.Name, inst, err)
		}
	}
	for _, c := range v.HelloReject {
		if _, err := ParseHello(c.Payload); err == nil {
			t.Errorf("%s: accepted", c.Name)
		}
	}
}

func TestVectorsResult(t *testing.T) {
	v := loadVectors(t)
	for _, c := range v.Result {
		r, err := DecodeResult([]byte(c.JSON))
		if err != nil {
			t.Errorf("%s: %v", c.Name, err)
			continue
		}
		if c.Release != nil {
			if r.Probe == nil {
				t.Errorf("%s: no probe to compare the release with", c.Name)
			} else if r.Probe.Release != *c.Release {
				t.Errorf("%s: decoded release %+q, want %+q", c.Name, r.Probe.Release, *c.Release)
			}
		}
		if c.Canonical {
			b, err := r.Encode()
			if err != nil || string(b) != c.JSON {
				t.Errorf("%s: re-encoded as %s (%v)", c.Name, b, err)
			}
		}
	}
	for _, c := range v.ResultReject {
		p := []byte(c.Hex)
		if c.JSON != nil {
			p = []byte(*c.JSON)
		}
		if _, err := DecodeResult(p); err == nil {
			t.Errorf("%s: accepted %s", c.Name, p)
		}
	}
}
