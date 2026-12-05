// Package stagewire is the private exchange between stage 0 (serve) and
// stage 1, the same binary started with the target credentials.
//
// Stage 1 gets these descriptors:
//
//	0, 1, 2  the operation's stdin, stdout and stderr
//	3        status pipe, stage 1 to stage 0 (records below)
//	4        request pipe, stage 0 to stage 1: one BindRequest, then one
//	         OpRequest, then EOF
//	5        connect only: the PTY slave
//
// Both pipes use the TPL/1 frame prefix, type:u8 | length:u32 | payload.
// Nothing call-specific travels in stage 1's argv or environment.
package stagewire

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
)

// Descriptor numbers in stage 1.
const (
	FDStatus  = 3
	FDRequest = 4
	FDPTY     = 5
)

// Subcommand is stage 1's fixed argv[1].
const Subcommand = "stage1"

// CommMarker is stage 1's task name until execve. An executable's basename
// never contains '/', so a different name proves that execve committed.
const CommMarker = "tp/stage1"

// Status record types.
const (
	RecVerified    byte = 1 // credentials and no_new_privs verified (empty)
	RecOpened      byte = 2 // file open succeeded (empty)
	RecExecAttempt byte = 3 // about to call execve (empty)
	RecError       byte = 4 // ErrorRecord JSON
	RecDone        byte = 5 // file operation finished (empty) or probe JSON
)

// Request message types.
const (
	ReqBind byte = 1
	ReqOp   byte = 2
)

// Bounds.
const (
	MaxRecord  = 64 << 10
	MaxRequest = 64 << 20
)

// ErrorRecord is the payload of RecError: the three RESULT error keys.
type ErrorRecord struct {
	Kind    string  `json:"kind"`
	Errno   *int    `json:"errno"`
	Syscall *string `json:"syscall"`
}

// Creds are full process credentials, as stage 1 must find them.
type Creds struct {
	RUID   uint32   `json:"ruid"`
	EUID   uint32   `json:"euid"`
	SUID   uint32   `json:"suid"`
	RGID   uint32   `json:"rgid"`
	EGID   uint32   `json:"egid"`
	SGID   uint32   `json:"sgid"`
	Groups []uint32 `json:"groups"` // effective set: EGID plus supplementary, sorted, unique
}

// BindRequest is what stage 1 needs before READY.
type BindRequest struct {
	Mode       byte  `json:"mode"`
	NoNewPrivs bool  `json:"no_new_privs"`
	Parent     int   `json:"parent"` // stage 0's PID
	Expect     Creds `json:"expect"`
}

// OpRequest is the validated operation, sent after READY and HEADER.
type OpRequest struct {
	Workdir []byte   `json:"workdir"`
	Cwd     []byte   `json:"cwd,omitempty"` // exec: absolute or relative to Workdir
	HasCwd  bool     `json:"has_cwd"`
	Path    []byte   `json:"path,omitempty"` // read/write
	Argv    [][]byte `json:"argv,omitempty"`
	Env     [][]byte `json:"env,omitempty"` // final environment
	Limit   uint64   `json:"limit"`
}

// Write sends one message.
func Write(w io.Writer, typ byte, payload []byte) error {
	b := make([]byte, 5+len(payload))
	b[0] = typ
	binary.BigEndian.PutUint32(b[1:], uint32(len(payload)))
	copy(b[5:], payload)
	_, err := w.Write(b)
	return err
}

// WriteJSON sends one message with a JSON payload.
func WriteJSON(w io.Writer, typ byte, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return Write(w, typ, b)
}

// ErrTruncated means the stream ended inside a message.
var ErrTruncated = errors.New("stream ended inside a message")

// Read receives one message of at most limit payload bytes. It returns
// io.EOF only at a message boundary.
func Read(r io.Reader, limit uint32) (byte, []byte, error) {
	var h [5]byte
	n, err := io.ReadFull(r, h[:])
	if err != nil {
		if n == 0 && err == io.EOF {
			return 0, nil, io.EOF
		}
		if err == io.ErrUnexpectedEOF || err == io.EOF {
			return 0, nil, ErrTruncated
		}
		return 0, nil, err
	}
	size := binary.BigEndian.Uint32(h[1:])
	if size > limit {
		return 0, nil, fmt.Errorf("message type %d has %d bytes, limit %d", h[0], size, limit)
	}
	p := make([]byte, size)
	if _, err := io.ReadFull(r, p); err != nil {
		if err == io.ErrUnexpectedEOF || err == io.EOF {
			return 0, nil, ErrTruncated
		}
		return 0, nil, err
	}
	return h[0], p, nil
}
