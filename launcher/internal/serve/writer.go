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
//
// A conditional control frame (READY) carries a start-by time. The frame is
// committed when the writer starts writing it, which it does only before
// that time; at or after it the writer drops the frame unwritten. Until it
// starts, the session can withdraw the frame, and finish drops it, so
// RESULT can follow HELLO without it (section 5.6).
type writer struct {
	f    *os.File
	hold func()      // test build: runs once before the first conditional frame
	data chan []byte // encoded OUT, ERR and file DATA frames
	wake chan struct{}
	dead chan struct{} // closed after the first write error
	done chan struct{} // closed when the loop exits

	mu     sync.Mutex
	ctrl   []ctrlFrame
	begun  map[byte]bool // conditional frame types the writer has started
	credit uint64
	final  []byte
	err    error
}

// ctrlFrame is a queued control frame.
type ctrlFrame struct {
	typ byte
	b   []byte    // encoded
	by  time.Time // start-by time; zero for an unconditional frame
}

// newWriter starts the writer. hold is nil outside test builds.
func newWriter(f *os.File, hold func()) *writer {
	w := &writer{
		f:     f,
		hold:  hold,
		data:  make(chan []byte, 2),
		wake:  make(chan struct{}, 1),
		dead:  make(chan struct{}),
		done:  make(chan struct{}),
		begun: map[byte]bool{},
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
	w.ctrl = append(w.ctrl, ctrlFrame{typ: typ, b: proto.Encode(typ, payload)})
	w.mu.Unlock()
	w.poke()
}

// offer queues a conditional control frame that the writer starts only
// before by, which must not be zero. See withdraw.
func (w *writer) offer(typ byte, payload []byte, by time.Time) {
	w.mu.Lock()
	w.ctrl = append(w.ctrl, ctrlFrame{typ: typ, b: proto.Encode(typ, payload), by: by})
	w.mu.Unlock()
	w.poke()
}

// withdraw removes the queued conditional frames of type typ that the
// writer has not started. It reports whether none of them will be written:
// false once the writer has started one, which commits it.
func (w *writer) withdraw(typ byte) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.dropConditional(func(c ctrlFrame) bool { return c.typ == typ })
	return !w.begun[typ]
}

// dropConditional removes the unstarted conditional frames that match.
// The caller holds w.mu.
func (w *writer) dropConditional(match func(ctrlFrame) bool) {
	kept := w.ctrl[:0]
	for _, c := range w.ctrl {
		if c.by.IsZero() || !match(c) {
			kept = append(kept, c)
		}
	}
	clear(w.ctrl[len(kept):])
	w.ctrl = kept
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

// finish writes RESULT after everything queued and stops. Conditional
// frames that have not started are dropped. It gives up at deadline, which
// also interrupts a blocked write.
func (w *writer) finish(result []byte, deadline time.Time) error {
	w.mu.Lock()
	w.dropConditional(func(ctrlFrame) bool { return true })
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

// next takes the control frame to write, if any. It drops a conditional
// frame whose start-by time has passed and marks one it returns as started.
// The caller holds w.mu.
func (w *writer) next() (b []byte, ok bool) {
	for len(w.ctrl) > 0 {
		c := w.ctrl[0]
		w.ctrl[0] = ctrlFrame{}
		w.ctrl = w.ctrl[1:]
		if !c.by.IsZero() {
			if !time.Now().Before(c.by) {
				continue // too late to start: never written
			}
			w.begun[c.typ] = true
		}
		return c.b, true
	}
	return nil, false
}

func (w *writer) loop() {
	defer close(w.done)
	for {
		w.mu.Lock()
		if w.hold != nil && len(w.ctrl) > 0 && !w.ctrl[0].by.IsZero() {
			// Test build: hold while the conditional frame is still queued.
			hold := w.hold
			w.hold = nil
			w.mu.Unlock()
			hold()
			continue
		}
		if f, ok := w.next(); ok {
			w.mu.Unlock()
			if !w.write(f) {
				return
			}
			continue
		}
		if w.credit > 0 {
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
