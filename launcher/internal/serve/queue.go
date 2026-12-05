package serve

import (
	"io"
	"sync"
)

// inQueue holds DATA payloads accepted under credit until the input pump
// writes them to the program, the file worker or the PTY. The frame reader
// only appends, so it never waits for a child to read.
type inQueue struct {
	mu      sync.Mutex
	bufs    [][]byte
	end     bool // END received: close the sink once drained
	aborted bool
	wake    chan struct{}
}

func newInQueue() *inQueue { return &inQueue{wake: make(chan struct{}, 1)} }

func (q *inQueue) poke() {
	select {
	case q.wake <- struct{}{}:
	default:
	}
}

func (q *inQueue) push(b []byte) {
	q.mu.Lock()
	q.bufs = append(q.bufs, b)
	q.mu.Unlock()
	q.poke()
}

func (q *inQueue) closeInput() {
	q.mu.Lock()
	q.end = true
	q.mu.Unlock()
	q.poke()
}

func (q *inQueue) abort() {
	q.mu.Lock()
	q.aborted = true
	q.bufs = nil
	q.mu.Unlock()
	q.poke()
}

// next blocks for the next buffer. It returns end when the input is complete
// and nothing is left, and ok=false after abort.
func (q *inQueue) next() (b []byte, end, ok bool) {
	for {
		q.mu.Lock()
		switch {
		case q.aborted:
			q.mu.Unlock()
			return nil, false, false
		case len(q.bufs) > 0:
			b = q.bufs[0]
			q.bufs = q.bufs[1:]
			q.mu.Unlock()
			return b, false, true
		case q.end:
			q.mu.Unlock()
			return nil, true, true
		}
		q.mu.Unlock()
		<-q.wake
	}
}

// pumpInput copies queued input to sink and grants credit for every byte
// consumed. Once the sink stops accepting input (the program closed its
// stdin), remaining and later bytes are discarded and still granted. On END
// it closes the sink if closeOnEnd is set. It returns when the input ends or
// the queue is aborted.
func pumpInput(q *inQueue, sink io.WriteCloser, closeOnEnd bool, grant func(int)) {
	discard := false
	for {
		b, end, ok := q.next()
		if !ok {
			return
		}
		if end {
			if closeOnEnd {
				sink.Close()
			}
			return
		}
		if discard {
			grant(len(b))
			continue
		}
		// Any write error (EPIPE when the reader closed, EIO from a hung-up
		// PTY) ends delivery; the bytes count as consumed either way.
		_, err := sink.Write(b)
		grant(len(b))
		if err != nil {
			discard = true
		}
	}
}
