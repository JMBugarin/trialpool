package proto

import (
	"bytes"
	"encoding/binary"
	"math"
)

// Modes (BIND MODE values).
const (
	ModeExec    byte = 1
	ModeRead    byte = 2
	ModeWrite   byte = 3
	ModeProbe   byte = 4
	ModeConnect byte = 5
)

// OpName returns the RESULT op name for a mode, or "" for an unknown mode.
func OpName(mode byte) string {
	switch mode {
	case ModeExec:
		return "exec"
	case ModeRead:
		return "read"
	case ModeWrite:
		return "write"
	case ModeProbe:
		return "probe"
	case ModeConnect:
		return "connect"
	}
	return ""
}

// Field tags.
const (
	TagMode       byte = 0x01
	TagUser       byte = 0x02
	TagInstance   byte = 0x03
	TagNoNewPrivs byte = 0x04
	TagWorkdir    byte = 0x05
	TagCwd        byte = 0x06
	TagPath       byte = 0x07
	TagArgv       byte = 0x08
	TagEnv        byte = 0x09
	TagTimeoutMS  byte = 0x0A
	TagLimit      byte = 0x0B
	TagBudgetMS   byte = 0x0C
	TagWinSize    byte = 0x0D
)

// Field bounds.
const (
	MaxArgv = 65536
	MaxEnv  = 4096
	// MaxDurationMS is the largest millisecond count that still fits a
	// signed 64-bit nanosecond duration.
	MaxDurationMS = math.MaxInt64 / 1_000_000
	// MaxLimit leaves room for the LIMIT+1 overflow check.
	MaxLimit = 1<<63 - 2
)

type field struct {
	tag   byte
	value []byte
}

// splitFields decodes version:u16 followed by tag:u8 | length:u32 | value.
func splitFields(p []byte) ([]field, error) {
	if len(p) < 2 {
		return nil, malformedf("payload has no version")
	}
	if v := binary.BigEndian.Uint16(p); v != Version {
		return nil, malformedf("version %d", v)
	}
	p = p[2:]
	var out []field
	for len(p) > 0 {
		if len(p) < 5 {
			return nil, malformedf("trailing %d bytes", len(p))
		}
		tag := p[0]
		n := binary.BigEndian.Uint32(p[1:5])
		p = p[5:]
		if uint64(n) > uint64(len(p)) {
			return nil, malformedf("field 0x%02x length %d exceeds the payload", tag, n)
		}
		out = append(out, field{tag: tag, value: p[:n]})
		p = p[n:]
	}
	return out, nil
}

// Bind is a decoded BIND.
type Bind struct {
	Mode       byte
	User       []byte // nil when absent: inherit the launcher's identity
	Instance   [InstanceLen]byte
	NoNewPrivs bool
}

// BindError is a malformed BIND. Mode is the MODE value when it was decoded,
// otherwise 0.
type BindError struct {
	Mode byte
	Err  error
}

func (e *BindError) Error() string { return "BIND: " + e.Err.Error() }
func (e *BindError) Unwrap() error { return e.Err }

// ParseBind decodes and validates a BIND payload.
func ParseBind(p []byte) (Bind, error) {
	var b Bind
	fail := func(err error) (Bind, error) { return Bind{}, &BindError{Mode: b.Mode, Err: err} }
	if len(p) > MaxBind {
		return fail(malformedf("%d bytes", len(p)))
	}
	fields, err := splitFields(p)
	if err != nil {
		return fail(err)
	}
	// MODE first, so later errors can report it.
	for _, f := range fields {
		if f.tag == TagMode && len(f.value) == 1 && OpName(f.value[0]) != "" {
			b.Mode = f.value[0]
			break
		}
	}
	seen := map[byte]bool{}
	for _, f := range fields {
		if seen[f.tag] {
			return fail(malformedf("duplicate field 0x%02x", f.tag))
		}
		seen[f.tag] = true
		switch f.tag {
		case TagMode:
			if len(f.value) != 1 || OpName(f.value[0]) == "" {
				return fail(malformedf("bad MODE"))
			}
		case TagUser:
			if len(f.value) == 0 || bytes.IndexByte(f.value, 0) >= 0 {
				return fail(malformedf("bad USER"))
			}
			b.User = bytes.Clone(f.value)
		case TagInstance:
			if len(f.value) != InstanceLen {
				return fail(malformedf("bad INSTANCE"))
			}
			copy(b.Instance[:], f.value)
		case TagNoNewPrivs:
			if len(f.value) != 1 || f.value[0] > 1 {
				return fail(malformedf("bad NO_NEW_PRIVS"))
			}
			b.NoNewPrivs = f.value[0] == 1
		default:
			return fail(malformedf("field 0x%02x is not allowed in BIND", f.tag))
		}
	}
	for _, t := range []byte{TagMode, TagInstance, TagNoNewPrivs} {
		if !seen[t] {
			return fail(malformedf("missing field 0x%02x", t))
		}
	}
	return b, nil
}

// Header is a decoded HEADER.
type Header struct {
	Workdir   []byte
	Cwd       []byte // nil when absent
	Path      []byte
	Argv      [][]byte
	Env       [][]byte // NAME=VALUE entries, names unique
	TimeoutMS uint64   // 0 when absent
	Limit     uint64
	BudgetMS  uint64
	WinSize   WinSize
}

// allowed lists the HEADER fields each mode accepts, and whether each is
// required.
var allowed = map[byte]map[byte]bool{
	ModeExec:    {TagWorkdir: true, TagCwd: false, TagArgv: true, TagEnv: false, TagTimeoutMS: false, TagBudgetMS: true},
	ModeRead:    {TagWorkdir: true, TagPath: true, TagLimit: true, TagBudgetMS: true},
	ModeWrite:   {TagWorkdir: true, TagPath: true, TagBudgetMS: true},
	ModeProbe:   {TagWorkdir: true, TagBudgetMS: true},
	ModeConnect: {TagWorkdir: true, TagArgv: true, TagEnv: false, TagBudgetMS: true, TagWinSize: true},
}

func nonemptyNoNUL(v []byte) bool { return len(v) > 0 && bytes.IndexByte(v, 0) < 0 }

func u64(v []byte) (uint64, bool) {
	if len(v) != 8 {
		return 0, false
	}
	return binary.BigEndian.Uint64(v), true
}

// ParseHeader decodes and validates a HEADER payload for mode.
func ParseHeader(mode byte, p []byte) (Header, error) {
	var h Header
	rules, ok := allowed[mode]
	if !ok {
		return h, malformedf("unknown mode %d", mode)
	}
	if len(p) > MaxHeader {
		return h, malformedf("HEADER has %d bytes", len(p))
	}
	fields, err := splitFields(p)
	if err != nil {
		return h, err
	}
	seen := map[byte]bool{}
	envNames := map[string]bool{}
	for _, f := range fields {
		if _, ok := rules[f.tag]; !ok {
			return h, malformedf("field 0x%02x is not allowed for %s", f.tag, OpName(mode))
		}
		if seen[f.tag] && f.tag != TagArgv && f.tag != TagEnv {
			return h, malformedf("duplicate field 0x%02x", f.tag)
		}
		seen[f.tag] = true
		v := f.value
		switch f.tag {
		case TagWorkdir:
			if !nonemptyNoNUL(v) || v[0] != '/' {
				return h, malformedf("bad WORKDIR")
			}
			h.Workdir = bytes.Clone(v)
		case TagCwd:
			if !nonemptyNoNUL(v) {
				return h, malformedf("bad CWD")
			}
			h.Cwd = bytes.Clone(v)
		case TagPath:
			if !nonemptyNoNUL(v) {
				return h, malformedf("bad PATH")
			}
			h.Path = bytes.Clone(v)
		case TagArgv:
			if len(h.Argv) == MaxArgv {
				return h, malformedf("more than %d ARGV fields", MaxArgv)
			}
			if bytes.IndexByte(v, 0) >= 0 {
				return h, malformedf("ARGV contains NUL")
			}
			if len(h.Argv) == 0 {
				if len(v) == 0 {
					return h, malformedf("empty program name")
				}
				if mode == ModeConnect && v[0] != '/' {
					return h, malformedf("connect program must be absolute")
				}
			}
			h.Argv = append(h.Argv, bytes.Clone(v))
		case TagEnv:
			if len(h.Env) == MaxEnv {
				return h, malformedf("more than %d ENV fields", MaxEnv)
			}
			i := bytes.IndexByte(v, '=')
			if i <= 0 || bytes.IndexByte(v, 0) >= 0 {
				return h, malformedf("bad ENV entry")
			}
			name := string(v[:i])
			if envNames[name] {
				return h, malformedf("duplicate ENV name")
			}
			envNames[name] = true
			h.Env = append(h.Env, bytes.Clone(v))
		case TagTimeoutMS:
			n, ok := u64(v)
			if !ok || n == 0 || n > MaxDurationMS {
				return h, malformedf("bad TIMEOUT_MS")
			}
			h.TimeoutMS = n
		case TagLimit:
			n, ok := u64(v)
			if !ok || n > MaxLimit {
				return h, malformedf("bad LIMIT")
			}
			h.Limit = n
		case TagBudgetMS:
			n, ok := u64(v)
			if !ok || n == 0 || n > MaxDurationMS {
				return h, malformedf("bad BUDGET_MS")
			}
			h.BudgetMS = n
		case TagWinSize:
			w, err := ParseWinSize(v)
			if err != nil {
				return h, err
			}
			h.WinSize = w
		}
	}
	for tag, required := range rules {
		if required && !seen[tag] {
			return h, malformedf("missing field 0x%02x", tag)
		}
	}
	if h.TimeoutMS != 0 && h.TimeoutMS >= h.BudgetMS {
		return h, malformedf("TIMEOUT_MS must be below BUDGET_MS")
	}
	return h, nil
}

// Builder encodes BIND and HEADER payloads. Hosts and tests use it.
type Builder struct{ b []byte }

// NewBuilder starts a payload with the version.
func NewBuilder() *Builder {
	b := &Builder{}
	b.b = binary.BigEndian.AppendUint16(b.b, Version)
	return b
}

// Raw appends one field.
func (b *Builder) Raw(tag byte, v []byte) *Builder {
	b.b = append(b.b, tag)
	b.b = binary.BigEndian.AppendUint32(b.b, uint32(len(v)))
	b.b = append(b.b, v...)
	return b
}

// U8 appends a one-byte field.
func (b *Builder) U8(tag byte, v byte) *Builder { return b.Raw(tag, []byte{v}) }

// U64 appends an eight-byte field.
func (b *Builder) U64(tag byte, v uint64) *Builder {
	return b.Raw(tag, binary.BigEndian.AppendUint64(nil, v))
}

// Str appends a string field.
func (b *Builder) Str(tag byte, v string) *Builder { return b.Raw(tag, []byte(v)) }

// Bytes returns the payload.
func (b *Builder) Bytes() []byte { return b.b }
