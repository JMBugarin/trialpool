package proto

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"strings"
	"unicode/utf8"
)

// RESULT status values.
const (
	StatusOK        = "ok"
	StatusExited    = "exited"
	StatusSignaled  = "signaled"
	StatusTimeout   = "timeout"
	StatusCancelled = "cancelled"
	StatusError     = "error"
)

// RESULT effects values.
const (
	EffectsNone     = "none"
	EffectsPossible = "possible"
)

// Error kinds.
const (
	KindBadHeader        = "badheader"
	KindProtocol         = "protocol"
	KindInstanceMismatch = "instance_mismatch"
	KindUserNotSupported = "usernotsupported"
	KindCwd              = "cwd"
	KindNotFound         = "notfound"
	KindNoExec           = "noexec"
	KindExec             = "exec"
	KindFile             = "file"
	KindIsDir            = "isdir"
	KindTooLarge         = "toolarge"
	KindDeadline         = "deadline"
	KindLaunchUnknown    = "launch_unknown"
	KindInternal         = "internal"
)

var kinds = []string{
	KindBadHeader, KindProtocol, KindInstanceMismatch, KindUserNotSupported,
	KindCwd, KindNotFound, KindNoExec, KindExec, KindFile, KindIsDir,
	KindTooLarge, KindDeadline, KindLaunchUnknown, KindInternal,
}

// ErrorInfo is RESULT's error object.
type ErrorInfo struct {
	Kind    string  `json:"kind"`
	Errno   *int    `json:"errno"`
	Syscall *string `json:"syscall"`
}

// Cleanup is RESULT's containment outcome.
type Cleanup struct {
	Verified  bool `json:"verified"`
	Survivors *int `json:"survivors"`
}

// Probe is RESULT's probe report.
type Probe struct {
	UID        uint32   `json:"uid"`
	GID        uint32   `json:"gid"`
	Groups     []uint32 `json:"groups"`
	NoNewPrivs bool     `json:"no_new_privs"`
	Arch       string   `json:"arch"`
	Release    string   `json:"release"`
}

// Result is the terminal RESULT document. Field order matches the wire.
type Result struct {
	V        int        `json:"v"`
	Op       *string    `json:"op"`
	Status   string     `json:"status"`
	ExitCode *int       `json:"exit_code"`
	Signal   *int       `json:"signal"`
	Effects  string     `json:"effects"`
	Error    *ErrorInfo `json:"error"`
	Cleanup  *Cleanup   `json:"cleanup"`
	Probe    *Probe     `json:"probe"`
}

// Ptr returns a pointer to v.
func Ptr[T any](v T) *T { return &v }

// Validate checks the cross-field rules of section 5.4. started reports
// whether STARTED was sent.
func (r *Result) Validate() error {
	if r.V != Version {
		return fmt.Errorf("v=%d", r.V)
	}
	op := ""
	if r.Op != nil {
		op = *r.Op
		if !slices.Contains([]string{"exec", "read", "write", "probe", "connect"}, op) {
			return fmt.Errorf("op %q", op)
		}
	}
	if r.Effects != EffectsNone && r.Effects != EffectsPossible {
		return fmt.Errorf("effects %q", r.Effects)
	}
	if op == "probe" && r.Effects != EffectsNone {
		return fmt.Errorf("probe with effects %q", r.Effects)
	}
	if (r.Status == StatusExited) != (r.ExitCode != nil) {
		return fmt.Errorf("exit_code with status %q", r.Status)
	}
	if r.ExitCode != nil && (*r.ExitCode < 0 || *r.ExitCode > 255) {
		return fmt.Errorf("exit_code %d", *r.ExitCode)
	}
	if (r.Status == StatusSignaled) != (r.Signal != nil) {
		return fmt.Errorf("signal with status %q", r.Status)
	}
	if r.Signal != nil && (*r.Signal < 1 || *r.Signal > 64) {
		return fmt.Errorf("signal %d", *r.Signal)
	}
	if (r.Status == StatusError) != (r.Error != nil) {
		return fmt.Errorf("error with status %q", r.Status)
	}
	if r.Error != nil {
		if !slices.Contains(kinds, r.Error.Kind) {
			return fmt.Errorf("error kind %q", r.Error.Kind)
		}
		if r.Error.Errno != nil && *r.Error.Errno <= 0 {
			return fmt.Errorf("errno %d", *r.Error.Errno)
		}
		if r.Error.Syscall != nil && !asciiName(*r.Error.Syscall) {
			return fmt.Errorf("syscall %q", *r.Error.Syscall)
		}
	}
	if r.Cleanup != nil {
		if r.Cleanup.Survivors != nil && *r.Cleanup.Survivors < 0 {
			return fmt.Errorf("survivors %d", *r.Cleanup.Survivors)
		}
		if r.Cleanup.Verified && (r.Cleanup.Survivors == nil || *r.Cleanup.Survivors != 0) {
			return fmt.Errorf("verified cleanup with survivors")
		}
	}
	if (r.Status == StatusTimeout || r.Status == StatusCancelled) && r.Cleanup == nil {
		return fmt.Errorf("status %q without cleanup", r.Status)
	}
	switch r.Status {
	case StatusOK:
		if op != "read" && op != "write" && op != "probe" {
			return fmt.Errorf("ok for op %q", op)
		}
	case StatusExited, StatusSignaled:
		if op != "exec" && op != "connect" {
			return fmt.Errorf("%s for op %q", r.Status, op)
		}
	case StatusTimeout:
		if op != "exec" && op != "read" && op != "write" {
			return fmt.Errorf("timeout for op %q", op)
		}
	case StatusCancelled, StatusError:
	default:
		return fmt.Errorf("status %q", r.Status)
	}
	if (r.Probe != nil) != (op == "probe" && r.Status == StatusOK) {
		return fmt.Errorf("probe object with op %q status %q", op, r.Status)
	}
	if p := r.Probe; p != nil {
		if p.Groups == nil || !slices.IsSorted(p.Groups) || len(slices.Compact(slices.Clone(p.Groups))) != len(p.Groups) {
			return fmt.Errorf("probe groups not sorted and unique")
		}
		if !slices.Contains(p.Groups, p.GID) {
			// The effective group set always holds the effective GID.
			return fmt.Errorf("probe groups without gid %d", p.GID)
		}
		if p.Arch != "amd64" && p.Arch != "arm64" {
			return fmt.Errorf("probe arch %q", p.Arch)
		}
		if !utf8.ValidString(p.Release) {
			return fmt.Errorf("probe release is not UTF-8")
		}
	}
	return nil
}

func asciiName(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '_') {
			return false
		}
	}
	return true
}

// Encode validates r and returns its JSON.
func (r *Result) Encode() ([]byte, error) {
	if err := r.Validate(); err != nil {
		return nil, fmt.Errorf("invalid RESULT: %w", err)
	}
	if r.Probe != nil {
		r.Probe.Release = strings.ToValidUTF8(r.Probe.Release, "�")
	}
	b, err := json.Marshal(r)
	if err != nil {
		return nil, err
	}
	if len(b) > MaxResult {
		return nil, fmt.Errorf("RESULT is %d bytes", len(b))
	}
	return b, nil
}

// DecodeResult parses a RESULT strictly: exact keys, no duplicates, null only
// where the document allows it, correct types and consistent values.
func DecodeResult(p []byte) (*Result, error) {
	if !utf8.Valid(p) {
		return nil, fmt.Errorf("RESULT is not UTF-8")
	}
	if err := checkKeys(p, []string{"v", "op", "status", "exit_code", "signal", "effects", "error", "cleanup", "probe"},
		"op", "exit_code", "signal", "error", "cleanup", "probe"); err != nil {
		return nil, err
	}
	if err := rejectNegativeZero(p); err != nil {
		return nil, err
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(p, &raw); err != nil {
		return nil, err
	}
	if e := raw["error"]; !isNull(e) {
		if err := checkKeys(e, []string{"kind", "errno", "syscall"}, "errno", "syscall"); err != nil {
			return nil, fmt.Errorf("error: %w", err)
		}
	}
	if c := raw["cleanup"]; !isNull(c) {
		if err := checkKeys(c, []string{"verified", "survivors"}, "survivors"); err != nil {
			return nil, fmt.Errorf("cleanup: %w", err)
		}
	}
	if pr := raw["probe"]; !isNull(pr) {
		if err := checkKeys(pr, []string{"uid", "gid", "groups", "no_new_privs", "arch", "release"}); err != nil {
			return nil, fmt.Errorf("probe: %w", err)
		}
		// encoding/json also decodes a null array element as zero.
		var fields struct {
			Groups []json.RawMessage `json:"groups"`
		}
		if err := json.Unmarshal(pr, &fields); err != nil {
			return nil, fmt.Errorf("probe: %w", err)
		}
		for _, g := range fields.Groups {
			if isNull(g) {
				return nil, fmt.Errorf("probe: null group")
			}
		}
	}
	dec := json.NewDecoder(bytes.NewReader(p))
	dec.DisallowUnknownFields()
	var r Result
	if err := dec.Decode(&r); err != nil {
		return nil, err
	}
	if err := r.Validate(); err != nil {
		return nil, err
	}
	return &r, nil
}

// rejectNegativeZero refuses the number -0 anywhere. Signed fields would
// accept it and unsigned ones would not; neither encoder writes it.
func rejectNegativeZero(p []byte) error {
	dec := json.NewDecoder(bytes.NewReader(p))
	dec.UseNumber()
	for {
		t, err := dec.Token()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		if n, ok := t.(json.Number); ok && n == "-0" {
			return fmt.Errorf("RESULT contains -0")
		}
	}
}

func isNull(m json.RawMessage) bool { return m == nil || string(bytes.TrimSpace(m)) == "null" }

// checkKeys requires p to be a JSON object with exactly the given keys, each
// once. Only the keys in nullable may be null: encoding/json would otherwise
// decode null into a non-pointer field as its zero value.
func checkKeys(p []byte, want []string, nullable ...string) error {
	dec := json.NewDecoder(bytes.NewReader(p))
	t, err := dec.Token()
	if err != nil {
		return err
	}
	if d, ok := t.(json.Delim); !ok || d != '{' {
		return fmt.Errorf("not an object")
	}
	seen := map[string]bool{}
	for dec.More() {
		t, err := dec.Token()
		if err != nil {
			return err
		}
		k := t.(string)
		if seen[k] {
			return fmt.Errorf("duplicate key %q", k)
		}
		if !slices.Contains(want, k) {
			return fmt.Errorf("unknown key %q", k)
		}
		seen[k] = true
		var v json.RawMessage
		if err := dec.Decode(&v); err != nil {
			return err
		}
		if isNull(v) && !slices.Contains(nullable, k) {
			return fmt.Errorf("key %q is null", k)
		}
	}
	if _, err := dec.Token(); err != nil {
		return err
	}
	if dec.More() {
		return fmt.Errorf("trailing data")
	}
	if _, err := dec.Token(); err == nil {
		return fmt.Errorf("trailing data")
	}
	for _, k := range want {
		if !seen[k] {
			return fmt.Errorf("missing key %q", k)
		}
	}
	return nil
}
