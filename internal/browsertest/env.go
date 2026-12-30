// package browsertest holds the tests every browser has to pass, with real
// traffic to a real server
package browsertest

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/pem"
	"fmt"
	"io"
	"log"
	"math/big"
	mathrand "math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/crossloom/spectre/pkg/spectre"
)

const (
	host  = "spectre.example"
	agent = "Mozilla/5.0 (test)"
	// what chrome has
	streamWindow = 6 << 20
	connWindow   = 15 << 20
	// for anything that should be over at once
	soon = 10 * time.Second
)

type New func(spectre.Config) (spectre.Client, error)

// a server, and a relay in front of it that counts, cuts and delays
type env struct {
	new     New
	library string
	dir     string
	ca      *authority
	front   string // address of the server
	relay   *relay
}

// what takes the tls port
type front struct {
	name  string
	start func(t *testing.T, e *env, backend http.Handler) (addr string)
}

func newEnv(t *testing.T, library string, new New, f front) *env {
	// short, for the sockets in it
	dir, err := os.MkdirTemp("", "sp")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	e := &env{new: new, library: library, dir: dir, ca: newAuthority(t)}
	e.write(t, "cert.pem", e.ca.issue(t, 90*24*time.Hour))
	e.write(t, "key.pem", e.ca.key)
	e.front = f.start(t, e, http.HandlerFunc(backend))
	e.relay = newRelay(t, e.front)
	return e
}

func (e *env) path(name string) string { return filepath.Join(e.dir, name) }

func (e *env) write(t *testing.T, name string, b []byte) {
	t.Helper()
	if err := os.WriteFile(e.path(name), b, 0o600); err != nil {
		t.Fatal(err)
	}
}

func (e *env) tls(t *testing.T) *tls.Config {
	cert, err := tls.LoadX509KeyPair(e.path("cert.pem"), e.path("key.pem"))
	if err != nil {
		t.Fatal(err)
	}
	return &tls.Config{Certificates: []tls.Certificate{cert}}
}

func (e *env) config(path string) spectre.Config {
	return spectre.Config{
		Library: e.library, URL: "https://" + host + path, Dial: e.relay.dial, RootCAs: e.ca.pem,
		UserAgent: agent, StreamWindow: streamWindow, ConnWindow: connWindow,
	}
}

func (e *env) client(t testing.TB, c spectre.Config) spectre.Client {
	t.Helper()
	client, err := e.new(c)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.Close() })
	return client
}

func open(t testing.TB, c spectre.Client) spectre.Stream {
	t.Helper()
	s, err := tryOpen(t, c)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func tryOpen(t testing.TB, c spectre.Client) (spectre.Stream, error) {
	ctx, cancel := context.WithTimeout(t.Context(), soon)
	defer cancel()
	s, err := c.Open(ctx, nil)
	if err == nil {
		s.SetDeadline(time.Now().Add(soon))
	}
	return s, err
}

func echo(s net.Conn, text string) error {
	if _, err := io.WriteString(s, text); err != nil {
		return fmt.Errorf("write: %w", err)
	}
	b := make([]byte, len(text))
	if _, err := io.ReadFull(s, b); err != nil {
		return fmt.Errorf("read: %w", err)
	}
	if string(b) != text {
		return fmt.Errorf("%q came back as %q", text, b)
	}
	return nil
}

// batch opens n streams at once and lets each echo
func batch(t *testing.T, c spectre.Client, n int) {
	t.Helper()
	errs := make(chan error, n)
	for i := range n {
		go func() {
			s, err := tryOpen(t, c)
			if err != nil {
				errs <- err
				return
			}
			defer s.Close()
			for range 3 {
				if err := echo(s, "stream "+strconv.Itoa(i)); err != nil {
					errs <- err
					return
				}
			}
			errs <- nil
		}()
	}
	for range n {
		if err := <-errs; err != nil {
			t.Errorf("one of %d streams: %v", n, err)
		}
	}
}

// what is behind the server
func backend(w http.ResponseWriter, r *http.Request) {
	rc := http.NewResponseController(w)
	arg := func(name string) int64 {
		n, _ := strconv.ParseInt(r.URL.Query().Get(name), 10, 64)
		return n
	}
	switch r.URL.Path {
	case "/s/echo": // as it arrives
		w.Header().Set("X-Agent", r.Header.Get("User-Agent"))
		w.Header().Set("X-Test", r.Header.Get("X-Test"))
		w.WriteHeader(http.StatusOK)
		rc.Flush()
		b := make([]byte, 64<<10)
		for {
			n, err := r.Body.Read(b)
			if n > 0 {
				if _, err := w.Write(b[:n]); err != nil {
					return
				}
				rc.Flush()
			}
			if err != nil {
				return
			}
		}
	case "/s/sum": // answers when the request has ended
		h := sha256.New()
		n, err := io.Copy(h, r.Body)
		if err == nil {
			fmt.Fprintf(w, "%d %x", n, h.Sum(nil))
		}
	case "/s/down": // n bytes, and the end after the request has ended
		w.WriteHeader(http.StatusOK)
		h := sha256.New()
		io.CopyN(io.MultiWriter(w, h), mathrand.NewChaCha8([32]byte{}), arg("n"))
		rc.Flush()
		io.Copy(io.Discard, r.Body)
		w.Write(h.Sum(nil))
	case "/s/first": // n bytes and the end, whatever the request does
		w.WriteHeader(http.StatusOK)
		io.CopyN(w, zeros{}, arg("n"))
	case "/s/status":
		w.Header().Set("X-Reason", "test")
		w.WriteHeader(int(arg("code")))
		io.WriteString(w, "no")
	case "/s/what": // the request, when it has ended
		n, err := io.Copy(io.Discard, r.Body)
		if err == nil {
			fmt.Fprintf(w, "%s %s length %d, %d", r.Method, r.URL.RequestURI(), r.ContentLength, n)
		}
	case "/s/silent": // no response before the request has ended
		io.Copy(io.Discard, r.Body)
	default:
		http.NotFound(w, r)
	}
}

type zeros struct{}

func (zeros) Read(b []byte) (int, error) {
	clear(b)
	return len(b), nil
}

type relay struct {
	addr string

	mu    sync.Mutex
	conns map[net.Conn]net.Conn
	hello [][]byte // first bytes of every connection
	most  int      // open at once
	dials int
	delay time.Duration // of a dial
	mode  mode
	flow  sync.RWMutex // held for writing while nothing gets through
}

type mode int

const (
	forward mode = iota
	silent       // takes a connection and says nothing
	hangUp       // closes it after the first bytes
)

func newRelay(t *testing.T, to string) *relay {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	r := &relay{addr: l.Addr().String(), conns: map[net.Conn]net.Conn{}}
	t.Cleanup(func() { l.Close(); r.cut() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go r.serve(c, to)
		}
	}()
	return r
}

func (r *relay) serve(c net.Conn, to string) {
	defer c.Close()
	b := make([]byte, 16<<10)
	n, err := io.ReadAtLeast(c, b, 5)
	if err != nil {
		return
	}
	up, err := net.Dial("tcp", to)
	if err != nil {
		return
	}
	defer up.Close()
	r.mu.Lock()
	r.hello = append(r.hello, b[:n:n])
	r.conns[c] = up
	r.most = max(r.most, len(r.conns))
	mode := r.mode
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		delete(r.conns, c)
		r.mu.Unlock()
	}()
	switch mode {
	case silent:
		io.Copy(io.Discard, c)
		return
	case hangUp:
		return
	}
	up.Write(b[:n])
	go func() {
		r.copy(up, c)
		up.Close()
	}()
	r.copy(c, up)
}

func (r *relay) copy(to, from net.Conn) {
	b := make([]byte, 256<<10)
	for {
		n, err := from.Read(b)
		if err != nil {
			return
		}
		r.flow.RLock()
		_, err = to.Write(b[:n])
		r.flow.RUnlock()
		if err != nil {
			return
		}
	}
}

// the Dial of the clients
func (r *relay) dial(ctx context.Context, network, addr string) (net.Conn, error) {
	if network != "tcp" || addr != host+":443" {
		return nil, fmt.Errorf("asked to dial %s %s", network, addr)
	}
	r.mu.Lock()
	delay := r.delay
	r.dials++
	r.mu.Unlock()
	select {
	case <-time.After(delay):
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return new(net.Dialer).DialContext(ctx, network, r.addr)
}

func (r *relay) set(f func()) {
	r.mu.Lock()
	defer r.mu.Unlock()
	f()
}

func (r *relay) open() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.conns)
}

// gone waits for the end of all connections
func (r *relay) gone(t *testing.T) {
	t.Helper()
	for from := time.Now(); r.open() > 0; time.Sleep(10 * time.Millisecond) {
		if time.Since(from) > soon {
			t.Fatal("a connection nobody needs is still there")
		}
	}
}

func (r *relay) cut() {
	r.mu.Lock()
	defer r.mu.Unlock()
	for c, up := range r.conns {
		c.Close()
		up.Close()
	}
}

// want checks how many tls connections there were, and that there was one at a
// time
func (r *relay) want(t *testing.T, n int) {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.hello) != n || r.dials != n || r.most > 1 {
		t.Errorf("%d tls connections, %d dials, %d connections at once, want %d, %d, 1", len(r.hello), r.dials, r.most, n, n)
	}
}

type authority struct {
	private  *ecdsa.PrivateKey
	cert     *x509.Certificate
	pem, key []byte
}

func newAuthority(t *testing.T) *authority {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	a := &authority{private: key, cert: &x509.Certificate{
		SerialNumber: big.NewInt(1), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(10 * 365 * 24 * time.Hour),
	}}
	a.cert.Subject.CommonName = "spectre test"
	a.pem = a.sign(t, a.cert)
	pkcs8, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	a.key = pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: pkcs8})
	return a
}

func (a *authority) sign(t *testing.T, c *x509.Certificate) []byte {
	der, err := x509.CreateCertificate(rand.Reader, c, a.cert, &a.private.PublicKey, a.private)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}

// issue makes a certificate that is valid for a time from an hour ago
func (a *authority) issue(t *testing.T, valid time.Duration) []byte {
	serial, _ := rand.Int(rand.Reader, big.NewInt(1<<60))
	from := time.Now().Add(-time.Hour)
	return a.sign(t, &x509.Certificate{
		SerialNumber: serial, NotBefore: from, NotAfter: from.Add(valid),
		DNSNames: []string{host, "localhost"}, IPAddresses: []net.IP{{10, 0, 0, 1}, net.IPv6loopback},
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	})
}

// goServer is the server of the go library, on systems nginx does not run on
var goServer = front{"go", func(t *testing.T, e *env, backend http.Handler) string {
	return startGo(t, e, backend, true)
}}

func startHTTP1(t *testing.T, e *env, backend http.Handler) string {
	return startGo(t, e, backend, false)
}

func startGo(t *testing.T, e *env, backend http.Handler, http2 bool) string {
	s := httptest.NewUnstartedServer(backend)
	s.Config.ErrorLog = log.New(io.Discard, "", 0)
	s.EnableHTTP2 = http2
	s.TLS = e.tls(t)
	s.StartTLS()
	t.Cleanup(func() {
		s.CloseClientConnections()
		s.Close()
	})
	return strings.TrimPrefix(s.URL, "https://")
}

func sum(b []byte) string {
	h := sha256.New()
	for part := range slices.Chunk(b, 1<<20) { // the runtime cannot interrupt a longer one
		h.Write(part)
	}
	return hex.EncodeToString(h.Sum(nil))
}
