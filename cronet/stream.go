package cronet

import (
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"runtime"
	"strconv"
	"sync"
	"time"
	"unsafe"

	"github.com/crossloom/spectre/internal/deadline"
	"github.com/crossloom/spectre/pkg/spectre"
)

const (
	bufSize = 64 << 10
	// buffers of one Write the library has at a time
	maxWrites = 4
)

// memory the library reads or writes between two callbacks
type buffer struct {
	data [bufSize]byte
	n    int // to write
	pin  runtime.Pinner
}

var buffers = sync.Pool{New: func() any { return new(buffer) }}

// a spectre.Stream. the callbacks of the library come on its network thread
// and only leave a note for Read and Write
type stream struct {
	c             *Client
	local, remote net.Addr // set before Open returns

	ready   chan struct{} // the request is on its way
	headers chan struct{} // the response headers are here
	failed  chan struct{} // closed with err

	reading  sync.Mutex // held by Read
	rest     []byte     // of in, not read yet
	eof      bool
	readBy   deadline.Deadline
	readable chan struct{}

	writing  sync.Mutex // held by Write and CloseWrite
	ended    bool       // CloseWrite was called
	writeBy  deadline.Deadline
	writable chan struct{}

	mu      sync.Mutex // also for calls with ptr, which is freed by the last callback
	ptr     uintptr    // 0 after the last callback
	err     error
	header  http.Header
	in      *buffer
	pending bool // in is with the library
	got     int  // bytes in in, once it is back
	out     []*buffer
	unsent  int // bytes in out
}

// streams by their pointer in the library
var streams sync.Map

func newStream(c *Client) *stream {
	return &stream{
		c: c, ready: make(chan struct{}), headers: make(chan struct{}), failed: make(chan struct{}),
		readable: make(chan struct{}, 1), writable: make(chan struct{}, 1),
	}
}

func signal(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

// fail is for the first error, later ones change nothing. s.mu is held
func (s *stream) fail(err error) {
	if s.err == nil {
		s.err = err
		close(s.failed)
	}
}

// end fails the stream and resets it
func (s *stream) end(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fail(err)
	if s.ptr != 0 {
		s.c.lib.streamCancel(s.ptr)
	}
}

func (s *stream) failure() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err
}

// Close is that of spectre.Stream
func (s *stream) Close() error {
	s.mu.Lock()
	if s.err != nil {
		s.err = net.ErrClosed // failed before, and from now on closed
	}
	s.mu.Unlock()
	s.end(net.ErrClosed)
	return nil
}

func (s *stream) LocalAddr() net.Addr  { return s.local }
func (s *stream) RemoteAddr() net.Addr { return s.remote }

func (s *stream) SetDeadline(t time.Time) error {
	s.readBy.Set(t)
	s.writeBy.Set(t)
	return nil
}

func (s *stream) SetReadDeadline(t time.Time) error {
	s.readBy.Set(t)
	return nil
}

func (s *stream) SetWriteDeadline(t time.Time) error {
	s.writeBy.Set(t)
	return nil
}

// Response is that of spectre.Stream
func (s *stream) Response() (http.Header, error) {
	late := s.readBy.Passed()
	if closed(late) {
		return nil, os.ErrDeadlineExceeded
	}
	select {
	case <-s.headers:
	case <-s.failed:
	case <-late:
		return nil, os.ErrDeadlineExceeded
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.header != nil {
		return s.header.Clone(), nil
	}
	return nil, s.err
}

func (s *stream) Read(b []byte) (int, error) {
	s.reading.Lock()
	defer s.reading.Unlock()
	for {
		late := s.readBy.Passed()
		if closed(late) {
			return 0, os.ErrDeadlineExceeded
		}
		if len(s.rest) == 0 && !s.eof {
			s.take()
		}
		err := s.failure()
		switch {
		case errors.Is(err, net.ErrClosed):
			return 0, err
		case len(s.rest) > 0:
			n := copy(b, s.rest)
			s.rest = s.rest[n:]
			return n, nil
		case s.eof:
			return 0, io.EOF
		case err != nil || len(b) == 0:
			return 0, err
		}
		if _, err := s.Response(); err != nil {
			return 0, err
		}
		s.ask()
		select {
		case <-s.readable:
		case <-s.failed:
		case <-late:
		}
	}
}

// take moves what the library has read to rest
func (s *stream) take() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.in == nil || s.pending {
		return
	}
	if s.got < 0 { // taken before, and all of it was read
		buffers.Put(s.in)
		s.in = nil
		return
	}
	s.rest, s.eof = s.in.data[:s.got], s.got == 0
	s.got = -1
}

// ask gives the library a buffer to read into, unless it has one
func (s *stream) ask() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.in != nil || s.ptr == 0 || s.err != nil {
		return
	}
	s.in = buffers.Get().(*buffer)
	s.in.pin.Pin(&s.in.data[0])
	s.pending = true
	s.c.lib.streamRead(s.ptr, &s.in.data[0], bufSize)
}

// Write returns when everything is sent. after a deadline n counts what the
// library has taken and still sends, so writing can go on with the rest
func (s *stream) Write(b []byte) (n int, err error) {
	s.writing.Lock()
	defer s.writing.Unlock()
	if s.ended {
		return 0, io.ErrClosedPipe
	}
	for {
		room := maxWrites
		if len(b) == 0 {
			room = 1 // all of them have to be back
		}
		if err := s.wait(room); err != nil {
			if !errors.Is(err, os.ErrDeadlineExceeded) {
				s.mu.Lock()
				n = max(0, n-s.unsent)
				s.mu.Unlock()
			}
			return n, err
		}
		if len(b) == 0 {
			return n, nil
		}
		k := s.give(b, false)
		n, b = n+k, b[k:]
	}
}

// CloseWrite is that of spectre.Stream
func (s *stream) CloseWrite() error {
	s.writing.Lock()
	defer s.writing.Unlock()
	if err := s.failure(); err != nil {
		return err
	}
	if !s.ended {
		s.ended = true
		s.give(nil, true)
	}
	return nil
}

// wait returns when the library has fewer than max buffers to send
func (s *stream) wait(max int) error {
	for {
		late := s.writeBy.Passed()
		if closed(late) {
			return os.ErrDeadlineExceeded
		}
		s.mu.Lock()
		n, err := len(s.out), s.err
		s.mu.Unlock()
		if err != nil {
			return err
		}
		if n < max {
			return nil
		}
		select {
		case <-s.writable:
		case <-s.failed:
		case <-late:
		}
	}
}

// give hands the library a copy of the beginning of b
func (s *stream) give(b []byte, end bool) int {
	buf := buffers.Get().(*buffer)
	buf.n = copy(buf.data[:], b)
	n := buf.n
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ptr == 0 {
		buffers.Put(buf)
		return n
	}
	buf.pin.Pin(&buf.data[0])
	s.out = append(s.out, buf)
	s.unsent += n
	s.c.lib.streamWrite(s.ptr, &buf.data[0], int32(n), end)
	return n
}

// stream callbacks. a c function that returns nothing may return anything, and
// windows wants a result

func onReady(ptr uintptr) uintptr {
	if s := find(ptr); s != nil {
		close(s.ready)
	}
	return 0
}

func onHeaders(ptr uintptr, h *headerArray, _ *byte) uintptr {
	s := find(ptr)
	if s == nil {
		return 0
	}
	status, header := 0, http.Header{}
	for _, f := range unsafe.Slice(h.headers, h.count) {
		if f.key == nil || f.value == nil {
			continue
		}
		switch key, value := goString(f.key), goString(f.value); key {
		case "":
		case ":status":
			status, _ = strconv.Atoi(value)
		default:
			header.Add(key, value)
		}
	}
	if status != http.StatusOK {
		s.end(&spectre.StatusError{Status: status, Header: header})
		return 0
	}
	s.mu.Lock()
	s.header = header
	s.mu.Unlock()
	close(s.headers)
	return 0
}

func onRead(ptr uintptr, _ *byte, n int32) uintptr {
	if s := find(ptr); s != nil {
		s.mu.Lock()
		s.in.pin.Unpin()
		s.pending, s.got = false, int(n)
		s.mu.Unlock()
		signal(s.readable)
	}
	return 0
}

func onWritten(ptr uintptr, _ *byte) uintptr {
	if s := find(ptr); s != nil {
		s.mu.Lock()
		buf := s.out[0] // they come back in order
		s.out = s.out[1:]
		s.unsent -= buf.n
		s.mu.Unlock()
		buf.pin.Unpin()
		buffers.Put(buf)
		signal(s.writable)
	}
	return 0
}

func onTrailers(uintptr, *headerArray) uintptr { return 0 }

func onSucceeded(ptr uintptr) uintptr { return last(ptr, nil) }

func onFailed(ptr uintptr, code int32) uintptr { return last(ptr, Error(code)) }

func onCanceled(ptr uintptr) uintptr { return last(ptr, errAborted) }

func find(ptr uintptr) *stream {
	if s, ok := streams.Load(ptr); ok {
		return s.(*stream)
	}
	return nil
}

// last is for the callback after which the library knows the stream and its
// buffers no more
func last(ptr uintptr, err error) uintptr {
	s := find(ptr)
	if s == nil {
		return 0
	}
	streams.Delete(ptr)
	s.mu.Lock()
	s.ptr = 0
	if err != nil {
		s.fail(err)
	}
	if s.pending {
		s.in.pin.Unpin()
		s.in, s.pending = nil, false
	}
	for _, buf := range s.out {
		buf.pin.Unpin()
	}
	s.out = nil
	s.c.lib.streamDestroy(ptr)
	s.mu.Unlock()
	signal(s.writable)
	s.c.mu.Lock()
	delete(s.c.open, s)
	s.c.mu.Unlock()
	s.c.live.Done()
	return 0
}
