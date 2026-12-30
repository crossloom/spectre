package cronet

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync/atomic"
	"time"
)

// one Open getting onto the connection, and the one dial it may cause
type start struct {
	began    time.Time
	url      string
	method   string
	header   *headerArray
	noBody   bool
	ctx      context.Context // for the dial
	cancel   context.CancelFunc
	done     chan struct{}
	orphaned chan struct{} // nobody waits for a connection

	// under Client.mu
	s        *stream
	unwanted bool // the Open has returned
	dialed   bool
	lost     bool     // see Client.again
	conn     net.Conn // held until the end, to break an abandoned handshake
	lent     loan
	err      error // what the library cannot know
}

var (
	errHandshake = errors.New("the server closed the connection or broke the protocol during the tls handshake")
	errAborted   = Error(-3)
)

// what connect returns
const (
	refused = -104 // the dial of this start failed, or is not made again
	// the dial belongs to no start. chromium lets a connection outlive the
	// stream it was for, and gives its end to whatever stream comes next
	stray = -11
)

// how often a call looks whether it can have the connection of another
const lookEvery = 10 * time.Millisecond

// chromium wants a spare connection when the first takes 250 ms
const spareAfter = 240 * time.Millisecond

// for this long after such a start a call may still be for its spare. it waits
// to see if the start it finds gets the connection there is
const (
	lateFor  = time.Second
	lateWait = 100 * time.Millisecond
)

func newStart(ctx context.Context, h *headerArray) *start {
	st := &start{began: time.Now(), header: h, done: make(chan struct{}), orphaned: make(chan struct{})}
	st.ctx, st.cancel = context.WithCancel(ctx)
	return st
}

// what Open returns
func (st *start) result() error {
	if closed(st.s.ready) {
		return nil
	}
	err := st.s.failure()
	if st.err != nil && !errors.Is(err, net.ErrClosed) {
		err = st.err
	}
	return fmt.Errorf("cronet: open: %w", err)
}

// release gives up our side of the connection. the library has its own, which
// ends too if the stream has not started
func (st *start) release(started bool) {
	if !started {
		if c, ok := st.conn.(*net.TCPConn); ok {
			c.CloseRead()
			c.CloseWrite()
		}
		st.conn.Close()
		return
	}
	if _, ok := st.conn.(*net.TCPConn); ok {
		st.conn.Close() // was duplicated
	}
}

// connect is called by the library on a thread of its own when it needs a
// connection. it owns the socket it gets.
//
// chromium dials more often than it is asked to: a spare connection when the
// first takes long, and a second try after a failed handshake. neither is made
// here. nothing tells what a call is for, and it can come when its start has
// ended and the next one is there. so a start has one dial, by whoever calls
// first, and gives the connection to the next call if that one drops it
func connect(engine uintptr, _ *byte, _ uint16) int {
	v, ok := clients.Load(engine)
	if !ok {
		return stray
	}
	c := v.(*Client)
	c.mu.Lock()
	st := c.start
	if st != nil && !st.dialed && time.Since(c.slow) < lateFor {
		c.mu.Unlock()
		select {
		case <-st.done: // it had a connection
			return stray
		case <-time.After(lateWait):
		}
		c.mu.Lock()
	}
	if st == nil || c.start != st {
		c.mu.Unlock()
		return stray
	}
	if st.dialed {
		c.mu.Unlock()
		return c.another(st)
	}
	st.dialed = true
	c.mu.Unlock()

	type result struct {
		conn net.Conn
		err  error
	}
	dialed := make(chan result, 1)
	go func() {
		conn, err := c.conf.Dial(st.ctx, "tcp", c.conf.Addr)
		if err == nil && conn == nil {
			err = errors.New("no connection and no error")
		}
		dialed <- result{conn, err}
	}()
	var r result
	select {
	case r = <-dialed:
	case <-st.ctx.Done():
		go func() {
			if r := <-dialed; r.err == nil {
				r.conn.Close()
			}
		}()
		return stray
	}
	var lent loan
	if r.err == nil {
		if lent, r.err = share(r.conn); r.err != nil {
			r.conn.Close()
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if r.err != nil {
		st.err = fmt.Errorf("dial: %w", r.err)
		return refused
	}
	if closed(st.done) {
		r.conn.Close()
		lent.sock.close()
		return stray
	}
	st.conn, st.lent = r.conn, lent
	return int(lent.sock.fd)
}

// another call for a start that has its dial
func (c *Client) another(st *start) int {
	look := func(first bool) (code int, ok bool) {
		c.mu.Lock()
		defer c.mu.Unlock()
		switch {
		case closed(st.done):
			return stray, true
		case st.err != nil:
			return refused, true
		case st.conn == nil || st.lent.open():
			return 0, false
		case st.lent.used():
			if first {
				st.err = errHandshake
			}
			return refused, first // the stream would get the error of a spare
		}
		lent, err := share(st.conn)
		if err != nil {
			st.err = err
			return refused, true
		}
		st.lent = lent
		return int(lent.sock.fd), true
	}
	for first := true; ; first = false {
		if code, ok := look(first); ok {
			return code
		}
		select {
		case <-st.done:
		case <-time.After(lookEvery):
		}
	}
}

// a socket the library has
type loan struct {
	sock socket
	open func() bool // it was not closed
	used func() bool // the library has sent something
}

// share makes a socket for the library out of a connection: a second handle of
// a tcp connection, or one end of a pair for any other. it can be done again if
// the library has closed the first without using it
func share(conn net.Conn) (loan, error) {
	if c, ok := conn.(*net.TCPConn); ok {
		sock, err := duplicate(c)
		return loan{sock, sock.open, func() bool { return sent(c) }}, err
	}
	sock, near, err := pair()
	if err != nil {
		return loan{}, err
	}
	var used atomic.Bool
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		first := make([]byte, 4096)
		n, _ := near.Read(first)
		if n == 0 {
			near.Close()
			return
		}
		used.Store(true)
		// a tls server is silent until the client has said something
		go func() {
			io.Copy(near, conn)
			near.Close()
		}()
		if _, err := conn.Write(first[:n]); err == nil {
			io.Copy(conn, near)
		}
		conn.Close()
	}()
	return loan{sock, func() bool { return !closed(ended) }, used.Load}, nil
}
