package serve

import (
	"bytes"
	"errors"
	"io"
	"os"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/JMBugarin/trialpool/launcher/internal/proto"
)

// TestWriterPriority: control frames and combined CREDIT go ahead of queued
// output between complete frames, and RESULT is last.
func TestWriterPriority(t *testing.T) {
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	wr := newWriter(w)
	stop := make(chan struct{})
	big := bytes.Repeat([]byte{'a'}, proto.MaxData)
	if err := wr.output(proto.FrameOut, big, stop); err != nil {
		t.Fatal(err)
	}
	for len(wr.data) != 0 {
		runtime.Gosched()
	}
	// The loop is now blocked writing the first frame into the full pipe.
	wr.output(proto.FrameErr, []byte("b"), stop)
	wr.output(proto.FrameOut, []byte("c"), stop)
	blocked := make(chan error, 1)
	go func() { blocked <- wr.output(proto.FrameOut, []byte("d"), stop) }()
	select {
	case <-blocked:
		t.Fatal("a third output frame was accepted while two were queued")
	case <-time.After(100 * time.Millisecond):
	}
	wr.control(proto.FrameStarted, proto.U32(42))
	wr.grant(5)
	wr.grant(7)
	var frames []proto.Frame
	var mu sync.Mutex
	readDone := make(chan error, 1)
	go func() {
		fr := proto.NewLauncherReader(r)
		for {
			f, err := fr.Next()
			if err != nil {
				readDone <- err
				return
			}
			mu.Lock()
			frames = append(frames, f)
			mu.Unlock()
		}
	}()
	if err := <-blocked; err != nil {
		t.Fatal(err)
	}
	// Wait until d is written before finishing.
	for len(wr.data) != 0 {
		runtime.Gosched()
	}
	if err := wr.finish([]byte(`{}`), time.Now().Add(5*time.Second)); err != nil {
		t.Fatal(err)
	}
	w.Close()
	if err := <-readDone; err != io.EOF {
		t.Fatal(err)
	}
	var got []string
	for _, f := range frames {
		switch f.Type {
		case proto.FrameOut, proto.FrameErr:
			got = append(got, string(f.Payload[:1]))
		case proto.FrameStarted:
			got = append(got, "STARTED")
		case proto.FrameCredit:
			got = append(got, "CREDIT"+string(rune('0'+f.Payload[3])))
		case proto.FrameResult:
			got = append(got, "RESULT")
		}
	}
	want := []string{"a", "STARTED", "CREDIT<", "b", "c", "d", "RESULT"} // '0'+12 == '<'
	if len(got) != len(want) {
		t.Fatalf("frames %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("frames %v, want %v", got, want)
		}
	}
}

// TestWriterFinishDeadline: a host that stops reading cannot hold RESULT
// forever, and output callers are released.
func TestWriterFinishDeadline(t *testing.T) {
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	defer w.Close()
	wr := newWriter(w)
	stop := make(chan struct{})
	big := bytes.Repeat([]byte{'a'}, proto.MaxData)
	wr.output(proto.FrameOut, big, stop)
	start := time.Now()
	if err := wr.finish([]byte(`{}`), time.Now().Add(300*time.Millisecond)); err == nil {
		t.Fatal("finish succeeded with no reader")
	}
	if time.Since(start) > 3*time.Second {
		t.Fatal("deadline not enforced")
	}
	select {
	case <-wr.dead:
	case <-time.After(3 * time.Second):
		t.Fatal("writer not marked dead after the write deadline")
	}
	if err := wr.output(proto.FrameOut, []byte("x"), stop); !errors.Is(err, errStopped) {
		t.Fatalf("output after failure: %v", err)
	}
}

type flakySink struct {
	mu     sync.Mutex
	got    []byte
	failAt int
	closed bool
}

func (s *flakySink) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.got) >= s.failAt {
		return 0, errors.New("EPIPE")
	}
	s.got = append(s.got, p...)
	return len(p), nil
}

func (s *flakySink) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	return nil
}

func TestPumpInput(t *testing.T) {
	q := newInQueue()
	sink := &flakySink{failAt: 1 << 30}
	var granted int
	done := make(chan struct{})
	go func() { pumpInput(q, sink, true, func(n int) { granted += n }); close(done) }()
	q.push([]byte("ab"))
	q.push([]byte("cde"))
	q.closeInput()
	<-done
	if string(sink.got) != "abcde" || !sink.closed || granted != 5 {
		t.Fatalf("got %q closed %v granted %d", sink.got, sink.closed, granted)
	}
	// After a write error the rest is discarded but still credited.
	q = newInQueue()
	sink = &flakySink{failAt: 2}
	granted = 0
	done = make(chan struct{})
	go func() { pumpInput(q, sink, false, func(n int) { granted += n }); close(done) }()
	for _, b := range []string{"ab", "cd", "efg", "h"} {
		q.push([]byte(b))
	}
	q.closeInput()
	<-done
	if string(sink.got) != "ab" || sink.closed || granted != 8 {
		t.Fatalf("got %q closed %v granted %d", sink.got, sink.closed, granted)
	}
	// Abort stops without closing.
	q = newInQueue()
	sink = &flakySink{failAt: 1 << 30}
	done = make(chan struct{})
	go func() { pumpInput(q, sink, true, func(int) {}); close(done) }()
	q.abort()
	<-done
	if sink.closed {
		t.Fatal("abort closed the sink")
	}
}
