package browsertest

import (
	"bufio"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/crossloom/spectre/pkg/spectre"
)

// frames of http/2, rfc 9113
const (
	frameData         = 0
	frameHeaders      = 1
	frameReset        = 3
	frameSettings     = 4
	framePing         = 6
	frameGoAway       = 7
	frameWindowUpdate = 8

	flagEnd        = 1 // also of settings and ping: ack
	flagEndHeaders = 4
)

type frame struct {
	kind, flags byte
	stream      uint32
	body        []byte
}

// an http/2 connection with nothing done by itself but answering requests with
// 200 and echoing data, for what other servers rarely do
type h2conn struct {
	net.Conn
	mu     sync.Mutex
	last   uint32 // stream
	frames chan frame
	alpn   string
	ended  atomic.Bool // the response of the only stream
}

func (c *h2conn) send(kind, flags byte, stream uint32, body []byte) {
	b := binary.BigEndian.AppendUint32(nil, uint32(len(body))<<8|uint32(kind))
	b = append(b, flags)
	b = binary.BigEndian.AppendUint32(b, stream)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.Write(append(b, body...))
}

func (c *h2conn) read(r io.Reader) (f frame, err error) {
	var h [9]byte
	if _, err := io.ReadFull(r, h[:]); err != nil {
		return f, err
	}
	f = frame{kind: h[3], flags: h[4], stream: binary.BigEndian.Uint32(h[5:])}
	f.body = make([]byte, binary.BigEndian.Uint32(h[:4])>>8)
	_, err = io.ReadFull(r, f.body)
	return f, err
}

func (c *h2conn) serve(limit uint32) {
	defer c.Close()
	defer close(c.frames)
	r := bufio.NewReader(c)
	preface := make([]byte, len("PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"))
	if _, err := io.ReadFull(r, preface); err != nil {
		return
	}
	c.alpn = c.Conn.(*tls.Conn).ConnectionState().NegotiatedProtocol
	const maxConcurrentStreams = 3
	c.send(frameSettings, 0, 0, binary.BigEndian.AppendUint32([]byte{0, maxConcurrentStreams}, limit))
	for {
		f, err := c.read(r)
		if err != nil {
			return
		}
		switch f.kind {
		case frameSettings, framePing:
			if f.flags&flagEnd == 0 {
				body := f.body
				if f.kind == frameSettings {
					body = nil
				}
				c.send(f.kind, flagEnd, 0, body)
			}
		case frameHeaders:
			c.mu.Lock()
			c.last = f.stream
			c.mu.Unlock()
			c.send(frameHeaders, flagEndHeaders, f.stream, []byte{0x88}) // :status 200
		case frameData:
			if c.ended.Load() {
				break
			}
			if len(f.body) > 0 {
				c.send(frameData, 0, f.stream, f.body)
				grow := binary.BigEndian.AppendUint32(nil, uint32(len(f.body)))
				c.send(frameWindowUpdate, 0, 0, grow)
				c.send(frameWindowUpdate, 0, f.stream, grow)
			}
			if f.flags&flagEnd != 0 {
				c.send(frameData, flagEnd, f.stream, nil)
			}
		}
		select {
		case c.frames <- f:
		default:
		}
	}
}

// goAway says that streams already seen go on and no other is taken
func (c *h2conn) goAway() {
	c.mu.Lock()
	last := c.last
	c.mu.Unlock()
	c.send(frameGoAway, 0, 0, binary.BigEndian.AppendUint64(nil, uint64(last)<<32))
}

// newH2 is an env whose server is an h2conn for every connection
func newH2(t *testing.T, library string, new New, limit uint32) (*env, chan *h2conn) {
	conns := make(chan *h2conn, 100)
	e := newEnv(t, library, new, front{"h2", func(t *testing.T, e *env, _ http.Handler) string {
		conf := e.tls(t)
		conf.NextProtos = []string{"h2"}
		l, err := tls.Listen("tcp", "127.0.0.1:0", conf)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { l.Close() })
		go func() {
			for {
				c, err := l.Accept()
				if err != nil {
					return
				}
				h := &h2conn{Conn: c, frames: make(chan frame, 100)}
				go h.serve(limit)
				conns <- h
			}
		}()
		return l.Addr().String()
	}})
	return e, conns
}

// what the server gets first: the windows of the config, and for a person to
// look at with -v the rest of it
func windows(t *testing.T, e *env, conns chan *h2conn) {
	conf := e.config("/a/path")
	conf.StreamWindow, conf.ConnWindow = 1<<20, 3<<20
	s := open(t, e.client(t, conf))
	if err := echo(s, "text"); err != nil {
		t.Fatal(err)
	}
	c := <-conns
	stream, conn := 0, 1<<16-1
	for f := range c.frames {
		switch f.kind {
		case frameSettings:
			for b := f.body; len(b) >= 6; b = b[6:] {
				id, value := binary.BigEndian.Uint16(b), binary.BigEndian.Uint32(b[2:])
				t.Logf("setting %d = %d", id, value)
				const initialWindowSize = 4
				if id == initialWindowSize {
					stream = int(value)
				}
			}
			continue
		case frameWindowUpdate:
			if f.stream == 0 {
				conn += int(binary.BigEndian.Uint32(f.body))
			}
			continue
		}
		break
	}
	if stream != conf.StreamWindow || conn != conf.ConnWindow || c.alpn != "h2" {
		t.Errorf("windows are %d and %d instead of %d and %d, alpn %q", stream, conn, conf.StreamWindow, conf.ConnWindow, c.alpn)
	}
}

// a retired connection keeps its streams, and there is never a third one
func goAway(t *testing.T, e *env, conns chan *h2conn) {
	c := e.client(t, e.config("/"))
	first := open(t, c)
	if err := echo(first, "one"); err != nil {
		t.Fatal(err)
	}
	(<-conns).goAway()
	time.Sleep(100 * time.Millisecond)
	batch(t, c, 20)
	second := open(t, c)
	if err := errors.Join(echo(second, "two"), echo(first, "one")); err != nil {
		t.Fatal(err)
	}
	if n := e.relay.open(); n != 2 {
		t.Errorf("%d connections", n)
	}
	(<-conns).goAway()
	time.Sleep(100 * time.Millisecond)
	type result struct {
		s   spectre.Stream
		err error
	}
	third := make(chan result)
	go func() {
		s, err := tryOpen(t, c)
		third <- result{s, err}
	}()
	select {
	case r := <-third:
		t.Fatalf("open with two retired connections: %v", r.err)
	case <-time.After(500 * time.Millisecond):
	}
	first.Close()
	r := <-third
	if r.err != nil {
		t.Fatal(r.err)
	}
	if err := errors.Join(echo(r.s, "three"), echo(second, "two")); err != nil {
		t.Error(err)
	}
	e.relay.mu.Lock()
	defer e.relay.mu.Unlock()
	if len(e.relay.hello) != 3 || e.relay.most != 2 {
		t.Errorf("%d tls connections, %d at once", len(e.relay.hello), e.relay.most)
	}
}

// more streams than the server allows wait for each other
func limited(t *testing.T, e *env, _ chan *h2conn) {
	c := e.client(t, e.config("/"))
	batch(t, c, 60)
	e.relay.want(t, 1)
	var all []spectre.Stream
	for range limitedStreams {
		all = append(all, open(t, c))
	}
	late := make(chan error)
	go func() {
		s, err := tryOpen(t, c)
		if err == nil {
			err = echo(s, "late")
		}
		late <- err
	}()
	select {
	case err := <-late:
		t.Fatalf("stream over the limit: %v", err)
	case <-time.After(300 * time.Millisecond):
	}
	all[0].Close()
	if err := <-late; err != nil {
		t.Error(err)
	}
	e.relay.want(t, 1)
}

const limitedStreams = 5

// the server ends the response and goes on reading
func end(t *testing.T, e *env, conns chan *h2conn) {
	s := open(t, e.client(t, e.config("/")))
	if err := echo(s, "text"); err != nil {
		t.Fatal(err)
	}
	c := <-conns
	c.ended.Store(true)
	c.send(frameData, flagEnd, 1, []byte("last"))
	b := make([]byte, 4)
	if _, err := io.ReadFull(s, b); err != nil || string(b) != "last" {
		t.Fatalf("%q, %v", b, err)
	}
	s.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
	n, err := s.Read(b)
	t.Log("end of a response while the request goes on:", n, err)
	s.SetReadDeadline(time.Now().Add(soon))
	if _, err := s.Write([]byte("more")); err != nil {
		t.Error(err)
	}
	s.CloseWrite()
	if n, err := s.Read(b); n != 0 || err != io.EOF {
		t.Errorf("%d, %v", n, err)
	}
}
