// package deadline is the read or write deadline of a net.Conn as a channel
package deadline

import (
	"sync"
	"time"
)

// the zero value has no deadline
type Deadline struct {
	mu    sync.Mutex
	timer *time.Timer
	ch    chan struct{}
}

// Passed closes when the deadline does. a new Set may replace it
func (d *Deadline) Passed() <-chan struct{} {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.ch == nil {
		d.ch = make(chan struct{})
	}
	return d.ch
}

func (d *Deadline) Set(t time.Time) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.timer != nil && !d.timer.Stop() {
		<-d.ch // the timer has fired and closes it
	}
	d.timer = nil
	if d.ch == nil || closed(d.ch) {
		d.ch = make(chan struct{})
	}
	if t.IsZero() {
		return
	}
	ch := d.ch
	if left := time.Until(t); left > 0 {
		d.timer = time.AfterFunc(left, func() { close(ch) })
	} else {
		close(ch)
	}
}

func closed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}
