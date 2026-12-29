package cronet

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"time"
)

// one Open getting onto the connection, and the one dial it may cause
type start struct {
	began    time.Time
	header   *headerArray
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
	sock     socket   // the library's copy of conn
	err      error    // what the library cannot know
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
// here. the call for a spare can come when its start has ended and the next one
// is there, so after a long start one call is refused. if it was no spare, the
// start is launched again
func connect(engine uintptr, _ *byte, _ uint16) int {
	v, ok := clients.Load(engine)
	if !ok {
		return stray
	}
	c := v.(*Client)
	c.mu.Lock()
	st := c.start
	if st != nil && !st.dialed && c.owed <= 0 && time.Since(c.slow) < lateFor {
		c.mu.Unlock()
		select {
		case <-st.done: // it had a connection
			return stray
		case <-time.After(lateWait):
		}
		c.mu.Lock()
	}
	if c.start != st || st == nil || !st.dialed && c.owed > 0 {
		c.owed = max(0, c.owed-1)
		c.mu.Unlock()
		return stray
	}
	if st.dialed {
		spare := st.conn == nil && st.err == nil || st.conn != nil && st.sock.open()
		if !spare && st.err == nil {
			st.err = errHandshake
		}
		if spare {
			c.owed--
		}
		c.mu.Unlock()
		if !spare {
			return refused
		}
		<-st.done // the stream would get the error
		return stray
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
	var sock socket
	if r.err == nil {
		if sock, r.err = share(r.conn); r.err != nil {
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
		sock.close()
		return stray
	}
	st.conn, st.sock = r.conn, sock
	return int(sock.fd)
}

// share makes a socket for the library out of a connection: a second handle of
// a tcp connection, or one end of a pair for any other
func share(conn net.Conn) (socket, error) {
	if c, ok := conn.(*net.TCPConn); ok {
		return duplicate(c)
	}
	sock, near, err := pair()
	if err != nil {
		return sock, err
	}
	go func() {
		io.Copy(conn, near)
		conn.Close()
	}()
	go func() {
		io.Copy(near, conn)
		near.Close()
	}()
	return sock, nil
}
