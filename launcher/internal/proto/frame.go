// Package proto implements the TPL/1 wire format shared by the host and the
// launcher: frames, BIND and HEADER fields, and the RESULT document.
//
// Every frame is
//
//	type:u8 | length:u32 (big-endian) | payload[length]
//
// Transport messages may split or combine frame bytes arbitrarily, so readers
// work on byte streams.
package proto

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

// Version is the TPL/1 version carried in HELLO, BIND and HEADER.
const Version = 1

// Host-to-launcher frame types.
const (
	FrameHeader byte = 0x01
	FrameData   byte = 0x02
	FrameEnd    byte = 0x03
	FrameCancel byte = 0x04
	FrameBind   byte = 0x05
	FrameResize byte = 0x06
)

// Launcher-to-host frame types.
const (
	FrameHello    byte = 0x10
	FrameStarted  byte = 0x11
	FrameOut      byte = 0x12
	FrameErr      byte = 0x13
	FrameFileData byte = 0x14
	FrameCredit   byte = 0x15
	FrameReady    byte = 0x16
	FrameResult   byte = 0x1F
)

// Size limits, in payload bytes.
const (
	MaxData     = 1 << 20  // DATA, OUT, ERR and file DATA
	MaxHeader   = 8 << 20  // HEADER
	MaxBind     = 4 << 10  // BIND
	MaxResult   = 64 << 10 // RESULT
	ResizeLen   = 4        // RESIZE: cols:u16 | rows:u16
	HelloLen    = 2 + InstanceLen
	InstanceLen = 32
	// InitialCredit is the DATA window the launcher grants after STARTED.
	InitialCredit = 4 << 20

	frameHeaderLen = 5
)

// ErrMalformed marks a framing or field violation.
var ErrMalformed = errors.New("malformed")

func malformedf(format string, args ...any) error {
	return fmt.Errorf("%w: "+format, append([]any{ErrMalformed}, args...)...)
}

// ErrTruncated means the stream ended inside a frame.
var ErrTruncated = fmt.Errorf("%w: stream ended inside a frame", ErrMalformed)

// hostLimits gives the payload bounds of each host-to-launcher frame type.
func hostLimits(typ byte) (lo, hi uint32, ok bool) {
	switch typ {
	case FrameHeader:
		return 0, MaxHeader, true
	case FrameData:
		return 1, MaxData, true
	case FrameEnd, FrameCancel:
		return 0, 0, true
	case FrameBind:
		return 0, MaxBind, true
	case FrameResize:
		return ResizeLen, ResizeLen, true
	}
	return 0, 0, false
}

// launcherLimits gives the payload bounds of each launcher-to-host frame type.
func launcherLimits(typ byte) (lo, hi uint32, ok bool) {
	switch typ {
	case FrameHello:
		return HelloLen, HelloLen, true
	case FrameStarted, FrameCredit:
		return 4, 4, true
	case FrameOut, FrameErr, FrameFileData:
		return 1, MaxData, true
	case FrameReady:
		return 0, 0, true
	case FrameResult:
		return 1, MaxResult, true
	}
	return 0, 0, false
}

// Frame is one decoded frame.
type Frame struct {
	Type    byte
	Payload []byte
}

// Reader decodes frames from a byte stream, validating each frame's type and
// length before allocating its payload.
type Reader struct {
	r      io.Reader
	limits func(byte) (uint32, uint32, bool)
	hdr    [frameHeaderLen]byte
}

// NewHostReader reads host-to-launcher frames (the launcher side).
func NewHostReader(r io.Reader) *Reader { return &Reader{r: r, limits: hostLimits} }

// NewLauncherReader reads launcher-to-host frames (the host side and tests).
func NewLauncherReader(r io.Reader) *Reader { return &Reader{r: r, limits: launcherLimits} }

// Next returns the next frame. It returns io.EOF only when the stream ends
// exactly at a frame boundary, and ErrTruncated when it ends inside a frame.
// An unknown type or a length outside the type's bounds is ErrMalformed.
// Other errors come from the underlying reader.
func (fr *Reader) Next() (Frame, error) {
	n, err := io.ReadFull(fr.r, fr.hdr[:])
	if err != nil {
		if n == 0 && err == io.EOF {
			return Frame{}, io.EOF
		}
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			return Frame{}, ErrTruncated
		}
		return Frame{}, err
	}
	typ := fr.hdr[0]
	size := binary.BigEndian.Uint32(fr.hdr[1:])
	lo, hi, ok := fr.limits(typ)
	if !ok {
		return Frame{}, malformedf("unknown frame type 0x%02x", typ)
	}
	if size < lo || size > hi {
		return Frame{}, malformedf("frame type 0x%02x has length %d, want %d..%d", typ, size, lo, hi)
	}
	payload := make([]byte, size)
	if _, err := io.ReadFull(fr.r, payload); err != nil {
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			return Frame{}, ErrTruncated
		}
		return Frame{}, err
	}
	return Frame{Type: typ, Payload: payload}, nil
}

// AppendFrame appends one encoded frame to dst.
func AppendFrame(dst []byte, typ byte, payload []byte) []byte {
	var h [frameHeaderLen]byte
	h[0] = typ
	binary.BigEndian.PutUint32(h[1:], uint32(len(payload)))
	dst = append(dst, h[:]...)
	return append(dst, payload...)
}

// Encode returns one encoded frame.
func Encode(typ byte, payload []byte) []byte {
	return AppendFrame(make([]byte, 0, frameHeaderLen+len(payload)), typ, payload)
}

// U32 encodes a big-endian u32 payload (STARTED, CREDIT).
func U32(n uint32) []byte {
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], n)
	return b[:]
}

// Hello encodes a HELLO payload.
func Hello(instance [InstanceLen]byte) []byte {
	b := make([]byte, HelloLen)
	binary.BigEndian.PutUint16(b, Version)
	copy(b[2:], instance[:])
	return b
}

// ParseHello decodes a HELLO payload.
func ParseHello(p []byte) ([InstanceLen]byte, error) {
	var inst [InstanceLen]byte
	if len(p) != HelloLen {
		return inst, malformedf("HELLO length %d", len(p))
	}
	if v := binary.BigEndian.Uint16(p); v != Version {
		return inst, malformedf("HELLO version %d", v)
	}
	copy(inst[:], p[2:])
	return inst, nil
}

// WinSize is a terminal size (RESIZE and WINSIZE).
type WinSize struct{ Cols, Rows uint16 }

// ParseWinSize decodes cols:u16 | rows:u16, both nonzero.
func ParseWinSize(p []byte) (WinSize, error) {
	if len(p) != ResizeLen {
		return WinSize{}, malformedf("window size has %d bytes", len(p))
	}
	w := WinSize{Cols: binary.BigEndian.Uint16(p), Rows: binary.BigEndian.Uint16(p[2:])}
	if w.Cols == 0 || w.Rows == 0 {
		return WinSize{}, malformedf("window size %dx%d", w.Cols, w.Rows)
	}
	return w, nil
}

// Bytes encodes w.
func (w WinSize) Bytes() []byte {
	b := make([]byte, ResizeLen)
	binary.BigEndian.PutUint16(b, w.Cols)
	binary.BigEndian.PutUint16(b[2:], w.Rows)
	return b
}
