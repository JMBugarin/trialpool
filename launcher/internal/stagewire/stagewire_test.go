package stagewire

import (
	"bytes"
	"errors"
	"io"
	"testing"
)

func TestRoundTrip(t *testing.T) {
	var b bytes.Buffer
	Write(&b, RecVerified, nil)
	WriteJSON(&b, RecError, ErrorRecord{Kind: "cwd", Errno: ptr(2), Syscall: ptr("chdir")})
	typ, p, err := Read(&b, MaxRecord)
	if err != nil || typ != RecVerified || len(p) != 0 {
		t.Fatal(typ, p, err)
	}
	typ, p, err = Read(&b, MaxRecord)
	if err != nil || typ != RecError || string(p) != `{"kind":"cwd","errno":2,"syscall":"chdir"}` {
		t.Fatalf("%d %s %v", typ, p, err)
	}
	if _, _, err := Read(&b, MaxRecord); err != io.EOF {
		t.Fatal(err)
	}
	Write(&b, RecDone, []byte("12345"))
	if _, _, err := Read(&b, 4); err == nil {
		t.Fatal("over-limit message accepted")
	}
	b.Reset()
	Write(&b, RecDone, []byte("12345"))
	short := bytes.NewReader(b.Bytes()[:7])
	if _, _, err := Read(short, MaxRecord); !errors.Is(err, ErrTruncated) {
		t.Fatal(err)
	}
}

func ptr[T any](v T) *T { return &v }
