package browsertest

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"runtime"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/crossloom/spectre/pkg/spectre"
)

// Run is the whole set
func Run(t *testing.T, library string, new New) {
	// alone, it counts goroutines and memory
	for _, f := range fronts {
		t.Run("many "+f.name, func(t *testing.T) { many(t, newEnv(t, library, new, f)) })
	}
	for _, f := range fronts {
		t.Run(f.name, func(t *testing.T) {
			t.Parallel()
			for name, test := range map[string]func(*testing.T, *env){
				"cold":        cold,
				"slow dial":   slowDial,
				"cut":         cut,
				"half close":  halfClose,
				"headers":     headers,
				"requests":    requests,
				"status":      status,
				"no response": noResponse,
				"certificate": certificate,
				"addresses":   addresses,
				"handshake":   handshake,
				"dial":        dial,
				"other conn":  otherConn,
				"deadlines":   deadlines,
				"cancel":      cancel,
				"close":       closing,
				"transfer":    transfer,
				"frozen":      frozen,
			} {
				t.Run(name, func(t *testing.T) {
					t.Parallel()
					test(t, newEnv(t, library, new, f))
				})
			}
		})
	}
	t.Run("http1", func(t *testing.T) {
		t.Parallel()
		http1(t, newEnv(t, library, new, front{"http1", startHTTP1}))
	})
	t.Run("h2", func(t *testing.T) {
		t.Parallel()
		for name, test := range map[string]func(*testing.T, *env, chan *h2conn){
			"windows": windows, "goaway": goAway, "limited": limited, "end": end,
		} {
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				limit := uint32(100)
				if name == "limited" {
					limit = limitedStreams
				}
				e, conns := newH2(t, library, new, limit)
				test(t, e, conns)
			})
		}
	})
}

// a server that does not speak http/2
func http1(t *testing.T, e *env) {
	s, err := tryOpen(t, e.client(t, e.config("/s/echo")))
	if err == nil {
		s.Close()
		t.Fatal("a stream over http/1.1")
	}
	t.Log(err)
	e.relay.want(t, 1)
}

func cold(t *testing.T, e *env) {
	c := e.client(t, e.config("/s/echo"))
	batch(t, c, 20)
	e.relay.want(t, 1)
	batch(t, c, 100)
	e.relay.want(t, 1)
	c.CloseConnections()
	batch(t, c, 20)
	e.relay.want(t, 2)
}

// browsers make a second connection when the first takes long
func slowDial(t *testing.T, e *env) {
	e.relay.set(func() { e.relay.delay = 700 * time.Millisecond })
	c := e.client(t, e.config("/s/echo"))
	batch(t, c, 20)
	time.Sleep(time.Second) // for a late one
	e.relay.want(t, 1)
}

// Spare is for a browser that asks for a spare connection when the first takes
// over 250 ms, with asks that come when the first is ready
func Spare(t *testing.T, library string, new New) {
	e := newEnv(t, library, new, goServer)
	rounds := 10
	if testing.Short() {
		rounds = 3
	}
	var wg sync.WaitGroup
	for i := range 16 {
		wg.Go(func() {
			var dials atomic.Int32
			conf := e.config("/s/echo")
			conf.Dial = func(ctx context.Context, network, _ string) (net.Conn, error) {
				dials.Add(1)
				time.Sleep(300 * time.Millisecond)
				conn, err := (&net.Dialer{}).DialContext(ctx, network, e.relay.addr)
				if err == nil && i%2 == 0 {
					conn = struct{ net.Conn }{conn} // one that is no socket
				}
				return conn, err
			}
			c := e.client(t, conf)
			for n := range rounds {
				for range 100 {
					s, err := tryOpen(t, c)
					if err != nil {
						t.Errorf("round %d: %v", n, err)
						return
					}
					s.Close()
				}
				if got := int(dials.Load()); got != n+1 {
					t.Errorf("%d dials in %d rounds", got, n+1)
					return
				}
				c.CloseConnections()
			}
		})
	}
	wg.Wait()
}

func cut(t *testing.T, e *env) {
	c := e.client(t, e.config("/s/echo"))
	for n, how := range []func(){e.relay.cut, c.CloseConnections} {
		var all []spectre.Stream
		for range 5 {
			s := open(t, c)
			if err := echo(s, "before"); err != nil {
				t.Fatal(err)
			}
			all = append(all, s)
		}
		read := make(chan error)
		for _, s := range all {
			go func() {
				_, err := s.Read(make([]byte, 1))
				read <- err
			}()
		}
		how()
		for range all {
			if err := <-read; err == nil || err == io.EOF || errors.Is(err, os.ErrDeadlineExceeded) {
				t.Errorf("read on a lost connection: %v", err)
			}
		}
		for _, s := range all {
			if _, err := s.Write([]byte("x")); err == nil {
				t.Error("write on a lost connection")
			}
			s.Close()
		}
		e.relay.gone(t)
		batch(t, c, 20)
		e.relay.want(t, n+2)
	}
}

func halfClose(t *testing.T, e *env) {
	s := open(t, e.client(t, e.config("/s/sum")))
	data := random(1 << 20)
	if _, err := s.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := s.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Write(data); err == nil {
		t.Error("write after CloseWrite")
	}
	if b, err := io.ReadAll(s); err != nil || string(b) != fmt.Sprintf("%d %s", len(data), sum(data)) {
		t.Errorf("response after the request: %q, %v", b, err)
	}

	// nothing is lost when the server is first, however late it is read
	for _, n := range []int64{0, 10, 3 << 20} {
		s := open(t, e.client(t, e.config(fmt.Sprintf("/s/first?n=%d", n))))
		time.Sleep(100 * time.Millisecond)
		if got, err := io.Copy(io.Discard, s); err != nil || got != n {
			t.Errorf("%d of %d bytes, %v", got, n, err)
		}
		if err := s.CloseWrite(); err != nil {
			t.Error(err)
		}
	}
}

func headers(t *testing.T, e *env) {
	c := e.client(t, e.config("/s/echo"))
	get := func(h http.Header) http.Header {
		t.Helper()
		s, err := c.Open(t.Context(), h)
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		s.SetDeadline(time.Now().Add(soon))
		h, err = s.Response()
		if err != nil {
			t.Fatal(err)
		}
		return h
	}
	if h := get(http.Header{"X-Test": {"a value"}}); h.Get("X-Agent") != agent || h.Get("X-Test") != "a value" {
		t.Errorf("the server saw %v", h)
	}
	if h := get(http.Header{"User-Agent": {"other"}}); h.Get("X-Agent") != "other" {
		t.Errorf("the server saw %v", h)
	}
	for _, h := range []http.Header{{"a b": {""}}, {"-x": {""}}, {"": {""}}, {"X": {"a\x00b"}}, {"X": {"a\r\nb: c"}}} {
		if s, err := c.Open(t.Context(), h); err == nil {
			s.Close()
			t.Errorf("header %q was sent", h)
		}
	}
	if err := echo(open(t, c), "after refused headers"); err != nil {
		t.Error(err)
	}
}

func requests(t *testing.T, e *env) {
	c := e.client(t, e.config("/s/echo?of=the+url"))
	for _, x := range []struct {
		r    spectre.Request
		body int
		want string
	}{
		{spectre.Request{Method: "GET", Path: "/s/what?a=b%20c&d", NoBody: true}, 0, "GET /s/what?a=b%20c&d length 0, 0"},
		{spectre.Request{Method: "POST", Path: "/s/what", NoBody: true}, 0, "POST /s/what length 0, 0"},
		{spectre.Request{Method: "PUT", Path: "/s/what", Header: http.Header{"Content-Length": {"100000"}}}, 100000, "PUT /s/what length 100000, 100000"},
		{spectre.Request{Method: "POST", Path: "/s/what"}, 10, "POST /s/what length -1, 10"},
	} {
		s, err := c.Do(t.Context(), x.r)
		if err != nil {
			t.Fatal(err)
		}
		s.SetDeadline(time.Now().Add(soon))
		if x.r.NoBody {
			if _, err := s.Write([]byte("x")); err == nil {
				t.Errorf("%s: write without a body", x.want)
			}
		} else if _, err := s.Write(random(x.body)); err != nil {
			t.Error(err)
		}
		if err := s.CloseWrite(); err != nil {
			t.Error(err)
		}
		if b, err := io.ReadAll(s); err != nil || string(b) != x.want {
			t.Errorf("%q, %v, want %q", b, err, x.want)
		}
		s.Close()
	}
	for _, r := range []spectre.Request{
		{Method: "GET", Path: ""}, {Method: "GET", Path: "s/what"}, {Method: "GET", Path: "//other.example/"},
		{Method: "GET", Path: "https://other.example/"}, {Method: "GET", Path: "/s/what#a"}, {Path: "/s/what"}, {Method: "GET /", Path: "/s/what"},
	} {
		if s, err := c.Do(t.Context(), r); err == nil {
			s.Close()
			t.Errorf("%+v was sent", r)
		}
	}
	e.relay.want(t, 1)
}

func status(t *testing.T, e *env) {
	for _, code := range []int{201, 302, 404, 503} {
		s := open(t, e.client(t, e.config(fmt.Sprintf("/s/status?code=%d", code))))
		_, response := s.Response()
		_, read := s.Read(make([]byte, 1))
		_, write := s.Write([]byte("x"))
		for what, err := range map[string]error{"response": response, "read": read, "write": write} {
			var bad *spectre.StatusError
			if !errors.As(err, &bad) || bad.Status != code || bad.Header.Get("X-Reason") != "test" {
				t.Errorf("%d, %s: %v", code, what, err)
			}
		}
	}
}

func noResponse(t *testing.T, e *env) {
	s := open(t, e.client(t, e.config("/s/silent")))
	if _, err := s.Write([]byte("before the response")); err != nil {
		t.Fatal(err)
	}
	s.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
	if _, err := s.Response(); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Errorf("response: %v", err)
	}
	s.SetReadDeadline(time.Now().Add(soon))
	if err := s.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	if n, err := s.Read(make([]byte, 1)); n != 0 || err != io.EOF {
		t.Errorf("read %d, %v", n, err)
	}
	if _, err := s.Response(); err != nil {
		t.Error(err)
	}
}

func certificate(t *testing.T, e *env) {
	other := newAuthority(t)
	c := e.config("/s/echo")
	c.RootCAs = other.pem
	if _, err := tryOpen(t, e.client(t, c)); err == nil || !strings.Contains(err.Error(), "CERT_AUTHORITY") {
		t.Errorf("certificate of an unknown authority: %v", err)
	}
	e.relay.want(t, 1)
	c.RootCAs = nil
	if _, err := tryOpen(t, e.client(t, c)); err == nil || !strings.Contains(err.Error(), "CERT_AUTHORITY") {
		t.Errorf("certificate the system does not know: %v", err)
	}
	e.relay.want(t, 2)
	c.RootCAs = append(other.pem, e.ca.pem...)
	if err := echo(open(t, e.client(t, c)), "second of two authorities"); err != nil {
		t.Error(err)
	}
	c.URL = "https://other.example/s/echo"
	c.Dial = func(ctx context.Context, network, _ string) (net.Conn, error) {
		return e.relay.dial(ctx, network, host+":443")
	}
	if _, err := tryOpen(t, e.client(t, c)); err == nil || !strings.Contains(err.Error(), "COMMON_NAME") {
		t.Errorf("certificate of another host: %v", err)
	}
	for _, bad := range [][]byte{{}, []byte("text"), []byte("-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n")} {
		c.RootCAs = bad
		if client, err := e.new(c); err == nil {
			client.Close()
			t.Errorf("root certificates %q were taken", bad)
		}
	}
}

// Dial gets what the url has, whatever that is
func addresses(t *testing.T, e *env) {
	for name, want := range map[string]string{
		"localhost": "localhost:443", "localhost:8443": "localhost:8443",
		"10.0.0.1": "10.0.0.1:443", "[::1]:8443": "[::1]:8443",
	} {
		c := e.config("")
		c.URL = "https://" + name + "/s/echo?a=b"
		c.Dial = func(ctx context.Context, network, addr string) (net.Conn, error) {
			if addr != want {
				t.Errorf("%s: asked to dial %s", name, addr)
			}
			return e.relay.dial(ctx, network, host+":443")
		}
		s, err := tryOpen(t, e.client(t, c))
		if err == nil {
			err = echo(s, name)
		}
		if err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// browsers try a failed handshake again
func handshake(t *testing.T, e *env) {
	e.relay.set(func() { e.relay.mode = hangUp })
	c := e.client(t, e.config("/s/echo"))
	_, err := tryOpen(t, c)
	if err == nil {
		t.Fatal("open without a server")
	}
	t.Log(err)
	e.relay.want(t, 1)
	e.relay.set(func() { e.relay.mode = forward })
	batch(t, c, 20)
	e.relay.want(t, 2)
}

func dial(t *testing.T, e *env) {
	conf := e.config("/s/echo")
	down := errors.New("no network")
	broken := true
	conf.Dial = func(ctx context.Context, network, addr string) (net.Conn, error) {
		if broken {
			return nil, down
		}
		return e.relay.dial(ctx, network, addr)
	}
	c := e.client(t, conf)
	if _, err := tryOpen(t, c); !errors.Is(err, down) {
		t.Errorf("open: %v", err)
	}
	broken = false
	if err := echo(open(t, c), "after"); err != nil {
		t.Error(err)
	}
	e.relay.want(t, 1)
}

// a connection that is not tcp to look at
type wrapped struct {
	net.Conn
	closed chan struct{}
}

func (w *wrapped) Close() error {
	select {
	case <-w.closed:
	default:
		close(w.closed)
	}
	return w.Conn.Close()
}

func otherConn(t *testing.T, e *env) {
	conf := e.config("/s/echo")
	w := &wrapped{closed: make(chan struct{})}
	conf.Dial = func(ctx context.Context, network, addr string) (net.Conn, error) {
		var err error
		w.Conn, err = e.relay.dial(ctx, network, addr)
		return w, err
	}
	c := e.client(t, conf)
	batch(t, c, 20)
	e.relay.want(t, 1)
	c.Close()
	select {
	case <-w.closed:
	case <-time.After(soon):
		t.Error("the connection is open after Close")
	}
}

func deadlines(t *testing.T, e *env) {
	s := open(t, e.client(t, e.config("/s/echo")))
	b := make([]byte, 5)
	for range 3 {
		s.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
		if n, err := s.Read(b); n != 0 || !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatalf("read %d, %v", n, err)
		}
	}
	s.SetReadDeadline(time.Now().Add(soon))
	if err := echo(s, "after a deadline"); err != nil {
		t.Error(err)
	}
	blocked := make(chan error)
	s.SetReadDeadline(time.Time{})
	go func() {
		_, err := s.Read(b)
		blocked <- err
	}()
	time.Sleep(50 * time.Millisecond)
	s.SetReadDeadline(time.Now())
	if err := <-blocked; !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Errorf("deadline during a read: %v", err)
	}

	// what is written around deadlines arrives once
	s = open(t, e.client(t, e.config("/s/sum")))
	data := random(24 << 20)
	e.relay.flow.Lock()
	late := 0
	for rest := data; len(rest) > 0; {
		s.SetWriteDeadline(time.Now().Add(100 * time.Millisecond))
		n, err := s.Write(rest)
		rest = rest[n:]
		if err == nil {
			continue
		}
		if !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatal(err)
		}
		if late++; late == 3 {
			e.relay.flow.Unlock()
		}
		if late > 100 {
			t.Fatal("writing does not go on")
		}
	}
	if late < 3 {
		e.relay.flow.Unlock()
		t.Error("nothing was late")
	}
	s.SetWriteDeadline(time.Time{})
	s.CloseWrite()
	if b, err := io.ReadAll(s); err != nil || string(b) != fmt.Sprintf("%d %s", len(data), sum(data)) {
		t.Errorf("the server got %q instead of %d %s, %v", b, len(data), sum(data), err)
	}
}

func cancel(t *testing.T, e *env) {
	c := e.client(t, e.config("/s/echo"))
	try := func(d time.Duration) error {
		ctx, cancel := context.WithTimeout(t.Context(), d)
		defer cancel()
		from := time.Now()
		s, err := c.Open(ctx, nil)
		if took := time.Since(from); took > d+time.Second {
			t.Errorf("open took %v, its deadline was %v", took, d)
		}
		if err == nil {
			s.Close()
		}
		return err
	}
	// gives up when the relay has got that far
	tryUntil := func(there func() bool) error {
		ctx, cancel := context.WithTimeout(t.Context(), soon)
		defer cancel()
		go func() {
			for ctx.Err() == nil {
				e.relay.mu.Lock()
				ok := there()
				e.relay.mu.Unlock()
				if ok {
					cancel()
				}
				time.Sleep(5 * time.Millisecond)
			}
		}()
		s, err := c.Open(ctx, nil)
		if err == nil {
			s.Close()
		}
		return err
	}

	e.relay.set(func() { e.relay.delay = time.Hour })
	if err := tryUntil(func() bool { return e.relay.dials > 0 }); !errors.Is(err, context.Canceled) {
		t.Errorf("open during the dial: %v", err)
	}
	e.relay.set(func() { e.relay.delay, e.relay.mode, e.relay.dials = 0, silent, 0 })
	if err := tryUntil(func() bool { return len(e.relay.hello) > 0 }); !errors.Is(err, context.Canceled) {
		t.Errorf("open during the handshake: %v", err)
	}
	e.relay.gone(t)
	e.relay.want(t, 1)

	// others can come at any moment of the end of an open
	for i := range 20 {
		delay := time.Duration(i%4) * 5 * time.Millisecond
		e.relay.set(func() { e.relay.mode, e.relay.delay = mode(i%3), delay })
		try(10 * time.Millisecond)
	}
	e.relay.set(func() { e.relay.mode, e.relay.delay = forward, 0 })
	if err := echo(open(t, c), "after many canceled"); err != nil {
		t.Error(err)
	}
	c.Close()
	e.relay.gone(t)
	e.relay.set(func() { e.relay.hello, e.relay.dials, e.relay.most = nil, 0, 0 })
	c = e.client(t, e.config("/s/echo"))

	// one that gives up does not break the handshake for the other
	e.relay.set(func() { e.relay.mode, e.relay.delay = forward, 500*time.Millisecond })
	first := make(chan error)
	go func() { first <- try(100 * time.Millisecond) }()
	time.Sleep(50 * time.Millisecond)
	s := open(t, c)
	if err := <-first; !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("first open: %v", err)
	}
	if err := echo(s, "second open"); err != nil {
		t.Error(err)
	}
	e.relay.want(t, 1)
}

func closing(t *testing.T, e *env) {
	c := e.client(t, e.config("/s/echo"))
	s := open(t, c)
	if err := echo(s, "open"); err != nil {
		t.Fatal(err)
	}
	errs := make(chan error)
	read := func(s net.Conn) {
		_, err := s.Read(make([]byte, 1))
		errs <- err
	}
	want := func(what string) {
		t.Helper()
		select {
		case err := <-errs:
			if !errors.Is(err, net.ErrClosed) {
				t.Errorf("%s: %v", what, err)
			}
		case <-time.After(soon):
			t.Errorf("%s hangs", what)
		}
	}
	go read(s)
	time.Sleep(20 * time.Millisecond)
	s.Close()
	want("read of a closed stream")
	if _, err := s.Write([]byte("x")); !errors.Is(err, net.ErrClosed) {
		t.Errorf("write to a closed stream: %v", err)
	}
	if err := echo(open(t, c), "another stream"); err != nil {
		t.Error(err)
	}
	e.relay.want(t, 1)

	go read(open(t, c))
	go func() {
		s := open(t, c)
		_, err := io.Copy(s, zeros{}) // nobody reads the echo
		errs <- err
	}()
	time.Sleep(100 * time.Millisecond)
	c.Close()
	want("read or write of a closed client")
	want("read or write of a closed client")
	_, err := c.Open(t.Context(), nil)
	if !errors.Is(err, net.ErrClosed) {
		t.Errorf("open of a closed client: %v", err)
	}
	c.CloseConnections()
	c.Close()

	// during the handshake
	e.relay.set(func() { e.relay.mode = silent })
	c = e.client(t, e.config("/s/echo"))
	for range 2 {
		go func() {
			_, err := c.Open(context.Background(), nil)
			errs <- err
		}()
	}
	time.Sleep(200 * time.Millisecond)
	c.Close()
	want("open of a closed client")
	want("open of a closed client")
}

// a connection that is open and lets nothing through
func frozen(t *testing.T, e *env) {
	if testing.Short() {
		t.Skip("takes 20 seconds")
	}
	c := e.client(t, e.config("/s/echo"))
	if err := echo(open(t, c), "before"); err != nil {
		t.Fatal(err)
	}
	time.Sleep(11 * time.Second)
	e.relay.flow.Lock()
	defer e.relay.flow.Unlock()
	from := time.Now()
	s := open(t, c)
	s.SetDeadline(from.Add(30 * time.Second))
	_, err := s.Response()
	t.Logf("%v after %v", err, time.Since(from).Round(100*time.Millisecond))
	if errors.Is(err, os.ErrDeadlineExceeded) {
		t.Error("the connection is still in use")
	}
}

// many short streams leave nothing behind
func many(t *testing.T, e *env) {
	c := e.client(t, e.config("/s/echo"))
	var refused atomic.Int32 // nginx retires a connection after 1000 streams
	run := func(n int) {
		t.Helper()
		const lanes = 50
		errs := make(chan error, lanes)
		for range lanes {
			go func() {
				for range n / lanes {
					s, err := tryOpen(t, c)
					if err != nil {
						errs <- err
						return
					}
					err = echo(s, "short")
					s.Close()
					if errors.Is(err, spectre.ErrRefused) {
						refused.Add(1)
						continue
					}
					if err != nil {
						errs <- err
						return
					}
				}
				errs <- nil
			}()
		}
		for range lanes {
			if err := <-errs; err != nil {
				t.Fatal(err)
			}
		}
	}
	n := 10000
	if testing.Short() {
		n = 3000
	}
	run(n)
	goroutines, memory := settled()
	from := time.Now()
	run(n)
	took := time.Since(from)
	g, m := settled()
	t.Logf("%d streams in %v, goroutines %d then %d, memory %d KiB then %d KiB", n, took.Round(time.Millisecond), goroutines, g, memory>>10, m>>10)
	if g > goroutines+20 {
		t.Error("goroutines are left behind")
	}
	if memory > 0 && m > memory+48<<20 && !testing.Short() {
		t.Error("memory is left behind")
	}
	e.relay.mu.Lock()
	defer e.relay.mu.Unlock()
	t.Logf("%d connections, %d at once, %d streams refused", len(e.relay.hello), e.relay.most, refused.Load())
	if e.relay.most > 2 {
		t.Errorf("%d connections at once", e.relay.most)
	}
}

func settled() (goroutines, memory int) {
	time.Sleep(300 * time.Millisecond)
	debug.FreeOSMemory()
	return runtime.NumGoroutine(), resident()
}

func transfer(t *testing.T, e *env) {
	size := 256 << 20
	if testing.Short() {
		size = 32 << 20
	}
	data := random(size)
	want := sum(data)
	rate := func(what string, from time.Time) {
		t.Logf("%s: %.0f Mbit/s", what, float64(size)*8/1e6/time.Since(from).Seconds())
	}
	long := time.Now().Add(time.Minute)

	from := time.Now()
	s := open(t, e.client(t, e.config("/s/sum")))
	s.SetDeadline(long)
	if n, err := io.Copy(s, bytes.NewReader(data)); err != nil || n != int64(size) {
		t.Fatalf("up: %d, %v", n, err)
	}
	s.CloseWrite()
	if b, err := io.ReadAll(s); err != nil || string(b) != fmt.Sprintf("%d %s", size, want) {
		t.Fatalf("up: %q, %v", b, err)
	}
	rate("up", from)

	from = time.Now()
	s = open(t, e.client(t, e.config(fmt.Sprintf("/s/down?n=%d", size))))
	s.SetDeadline(long)
	h := sha256.New()
	if n, err := io.CopyN(h, s, int64(size)); err != nil {
		t.Fatalf("down: %d, %v", n, err)
	}
	rate("down", from)
	s.CloseWrite()
	if b, err := io.ReadAll(s); err != nil || !bytes.Equal(b, h.Sum(nil)) {
		t.Fatalf("down: other bytes, %v", err)
	}

	from = time.Now()
	s = open(t, e.client(t, e.config("/s/echo")))
	s.SetDeadline(long)
	wrote := make(chan error, 1)
	go func() {
		_, err := s.Write(data)
		wrote <- errors.Join(err, s.CloseWrite())
	}()
	h = sha256.New()
	if n, err := io.Copy(h, s); err != nil || n != int64(size) || fmt.Sprintf("%x", h.Sum(nil)) != want {
		t.Fatalf("both ways: %d, %v", n, err)
	}
	if err := <-wrote; err != nil {
		t.Fatal(err)
	}
	rate("both ways at once", from)
}

func random(n int) []byte {
	b := make([]byte, n)
	for part := range slices.Chunk(b, 1<<20) { // the runtime cannot interrupt a longer one
		rand.Read(part)
	}
	return b
}
