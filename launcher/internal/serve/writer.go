package serve

import (
	"errors"
	"math"
	"os"
	"sync"
	"time"

	"github.com/JMBugarin/trialpool/launcher/internal/proto"
)

// writer owns the launcher's stdout. Control frames (HELLO, READY, STARTED,
// CREDIT) go ahead of queued output between complete frames, at most two
// output frames wait, and RESULT is always last.
type writer struct {
	f    *os.File
	data chan []byte // encoded OUT, ERR and file DATA frames
	wake chan struct{}
	dead chan struct{} // closed after the first write error
	done chan struct{} // closed when the loop exits

	mu     sync.Mutex
	ctrl   [][]byte
	credit uint64
	final  []byte
	err    error
}

func newWriter(f *os.File) *writer {
	w := &writer{
		f:    f,
		data: make(chan []byte, 2),
		wake: make(chan struct{}, 1),
		dead: make(chan struct{}),
		done: make(chan struct{}),
	}
	go w.loop()
	return w
}

func (w *writer) poke() {
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

// control queues a control frame.
func (w *writer) control(typ byte, payload []byte) {
	w.mu.Lock()
	w.ctrl = append(w.ctrl, proto.Encode(typ, payload))
	w.mu.Unlock()
	w.poke()
}

// grant queues n bytes of CREDIT. Pending grants are combined.
func (w *writer) grant(n int) {
	if n <= 0 {
		return
	}
	w.mu.Lock()
	w.credit += uint64(n)
	w.mu.Unlock()
	w.poke()
}

var errStopped = errors.New("output stopped")

// output queues an output frame, waiting while two are queued. It returns
// errStopped when stop closes or the writer has failed.
func (w *writer) output(typ byte, payload []byte, stop <-chan struct{}) error {
	f := proto.Encode(typ, payload)
	// Check for a stop first: select picks at random among ready cases.
	select {
	case <-stop:
		return errStopped
	case <-w.dead:
		return errStopped
	default:
	}
	select {
	case w.data <- f:
		w.poke()
		return nil
	case <-stop:
		return errStopped
	case <-w.dead:
		return errStopped
	}
}

// finish writes RESULT after everything queued and stops. It gives up at
// deadline, which also interrupts a blocked write.
func (w *writer) finish(result []byte, deadline time.Time) error {
	w.mu.Lock()
	w.final = proto.Encode(proto.FrameResult, result)
	w.mu.Unlock()
	_ = w.f.SetWriteDeadline(deadline)
	w.poke()
	t := time.NewTimer(time.Until(deadline))
	defer t.Stop()
	select {
	case <-w.done:
	case <-t.C:
		return errors.New("RESULT not written before the deadline")
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.err
}

func (w *writer) write(b []byte) bool {
	for len(b) > 0 {
		n, err := w.f.Write(b)
		if err != nil {
			w.mu.Lock()
			w.err = err
			w.mu.Unlock()
			close(w.dead)
			return false
		}
		b = b[n:]
	}
	return true
}

func (w *writer) loop() {
	defer close(w.done)
	for {
		w.mu.Lock()
		switch {
		case len(w.ctrl) > 0:
			f := w.ctrl[0]
			w.ctrl = w.ctrl[1:]
			w.mu.Unlock()
			if !w.write(f) {
				return
			}
			continue
		case w.credit > 0:
			n := min(w.credit, math.MaxUint32)
			w.credit -= n
			w.mu.Unlock()
			if !w.write(proto.Encode(proto.FrameCredit, proto.U32(uint32(n)))) {
				return
			}
			continue
		}
		final := w.final
		w.mu.Unlock()
		select {
		case f := <-w.data:
			if !w.write(f) {
				return
			}
			continue
		default:
		}
		if final != nil {
			w.write(final)
			return
		}
		select {
		case f := <-w.data:
			if !w.write(f) {
				return
			}
		case <-w.wake:
		}
	}
}
