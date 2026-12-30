// package cronet is the network stack of chromium as a spectre client
package cronet

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"
	"unsafe"

	"github.com/crossloom/spectre/pkg/spectre"
)

// connections at a time: the one in use, and an older one the server has
// retired, until its streams end
const maxConns = 2

// net::MEDIUM, what a fetch of a page has
const priority = 4

// a spectre.Client
type Client struct {
	conf    *spectre.Checked
	lib     *lib
	engine  uintptr
	streams uintptr       // the stream_engine
	turn    chan struct{} // held by the one stream that is starting

	ctx    context.Context // ends with Close
	cancel context.CancelFunc
	using  sync.RWMutex // held for writing while the engine is destroyed
	gone   chan struct{}
	live   sync.WaitGroup // streams the library knows

	mu            sync.Mutex
	closed        bool
	open          map[*stream]struct{}
	waiting       int // calls of Open
	start         *start
	slow          time.Time // end of the last start that may have asked for a spare connection
	local, remote net.Addr
}

var _ spectre.Client = (*Client)(nil)

// clients by engine, for connect
var clients sync.Map

// New makes a client. it connects with the first Open
func New(conf spectre.Config) (*Client, error) {
	c, err := newClient(conf)
	if err != nil {
		return nil, fmt.Errorf("cronet: %w", err)
	}
	return c, nil
}

func newClient(conf spectre.Config) (*Client, error) {
	checked, err := conf.Check()
	if err != nil {
		return nil, err
	}
	if strings.ContainsRune(conf.UserAgent, 0) {
		return nil, errors.New("user agent: zero byte")
	}
	l, err := load(conf.Library)
	if err != nil {
		return nil, err
	}
	options, err := json.Marshal(map[string]any{
		"HTTP2Options": map[string]int{
			"initial_window_size":          conf.StreamWindow,
			"session_max_recv_window_size": conf.ConnWindow,
		},
		"SocketPoolOptions": map[string]int{"max_sockets_per_group": maxConns},
		// no lookups: the address is made up and Dial gets the name
		"HostResolverRules": map[string]string{"host_resolver_rules": "MAP * 192.0.2.1"},
	})
	if err != nil {
		return nil, err
	}

	c := &Client{
		conf: checked, lib: l,
		turn: make(chan struct{}, 1), gone: make(chan struct{}),
		open: map[*stream]struct{}{},
	}
	c.ctx, c.cancel = context.WithCancel(context.Background())
	c.engine = l.engineCreate()
	if conf.RootCAs != nil {
		v := l.verifier(string(conf.RootCAs))
		if v == 0 {
			l.engineDestroy(c.engine)
			return nil, errors.New("root cas: no certificate in the pem")
		}
		l.engineVerifier(c.engine, v)
	}
	clients.Store(c.engine, c)
	l.engineDialer(c.engine, l.dial, c.engine)
	params := l.paramsCreate()
	defer l.paramsDestroy(params)
	l.paramsCheck(params, false)
	l.paramsQUIC(params, false)
	l.paramsHTTP2(params, true)
	l.paramsAgent(params, conf.UserAgent)
	l.paramsOptions(params, string(options))
	if code := l.engineStart(c.engine, params); code != 0 {
		clients.Delete(c.engine)
		l.engineDestroy(c.engine)
		return nil, fmt.Errorf("the engine does not start: %d", code)
	}
	c.streams = l.engineStreams(c.engine)
	return c, nil
}

// Version is the version of chromium in the library
func (c *Client) Version() string {
	c.using.RLock()
	defer c.using.RUnlock()
	if c.engine == 0 {
		return ""
	}
	return c.lib.engineVersion(c.engine)
}

// Open is that of spectre.Client. streams start one after another, so at most
// one handshake is under way
func (c *Client) Open(ctx context.Context, header http.Header) (spectre.Stream, error) {
	return c.do(ctx, c.conf.URL, spectre.Request{Method: "POST", Header: header})
}

// Do is that of spectre.Client
func (c *Client) Do(ctx context.Context, r spectre.Request) (spectre.Stream, error) {
	u, err := url.ParseRequestURI(r.Path)
	if err != nil || !strings.HasPrefix(r.Path, "/") || strings.HasPrefix(r.Path, "//") || strings.ContainsRune(r.Path, '#') {
		return nil, fmt.Errorf("cronet: path %q must be /path", r.Path)
	}
	if r.Method == "" || strings.ContainsFunc(r.Method, func(c rune) bool { return c < 'A' || c > 'Z' }) {
		return nil, fmt.Errorf("cronet: method %q", r.Method)
	}
	return c.do(ctx, "https://"+c.conf.Host+u.RequestURI(), r)
}

func (c *Client) do(ctx context.Context, url string, r spectre.Request) (spectre.Stream, error) {
	h, err := newHeaders(r.Header)
	if err != nil {
		return nil, fmt.Errorf("cronet: %w", err)
	}
	c.enter()
	defer c.leave()
	select {
	case c.turn <- struct{}{}:
	case <-ctx.Done():
		return nil, context.Cause(ctx)
	case <-c.ctx.Done():
		return nil, net.ErrClosed
	}
	if ctx.Err() != nil {
		<-c.turn
		return nil, context.Cause(ctx)
	}
	st := newStart(c.ctx, h)
	st.url, st.method, st.noBody = url, r.Method, r.NoBody
	if err := c.launch(st); err != nil {
		st.cancel()
		<-c.turn
		return nil, err
	}
	go c.run(st)
	select {
	case <-st.done:
		if err := st.result(); err != nil {
			return nil, err
		}
		return st.s, nil
	case <-ctx.Done():
		// others may need the connection that is being made
		c.mu.Lock()
		st.unwanted = true
		ended := closed(st.done)
		c.mu.Unlock()
		if ended {
			st.s.Close()
		}
		return nil, context.Cause(ctx)
	}
}

func (c *Client) enter() {
	c.mu.Lock()
	c.waiting++
	c.mu.Unlock()
}

func (c *Client) leave() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.waiting--; c.waiting == 0 && c.start != nil && !closed(c.start.orphaned) {
		close(c.start.orphaned)
	}
}

// launch hands the library a stream. the caller has the turn
func (c *Client) launch(st *start) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return net.ErrClosed
	}
	s := newStream(c)
	s.ended = st.noBody
	s.ptr = c.lib.streamCreate(c.streams, 0, unsafe.Pointer(&c.lib.callbacks))
	streams.Store(s.ptr, s)
	c.start, st.s = st, s
	if code := c.lib.streamStart(s.ptr, st.url, priority, st.method, st.header, st.noBody); code != 0 {
		c.start = nil
		streams.Delete(s.ptr)
		c.lib.streamDestroy(s.ptr)
		return fmt.Errorf("cronet: the library refuses the url or header %d", code)
	}
	c.open[s] = struct{}{}
	c.live.Add(1)
	return nil
}

// run waits for the end of a start and gives the turn to the next
func (c *Client) run(st *start) {
	for {
		select {
		case <-st.s.ready:
		case <-st.s.failed:
			if c.again(st) {
				continue
			}
		case <-st.orphaned:
			st.s.end(context.Canceled)
		}
		break
	}
	c.mu.Lock()
	c.start = nil
	if st.dialed && time.Since(st.began) >= spareAfter {
		c.slow = time.Now()
	}
	s, conn, ok := st.s, st.conn, closed(st.s.ready)
	if conn != nil && ok {
		c.local, c.remote = conn.LocalAddr(), conn.RemoteAddr()
	}
	s.local, s.remote = c.local, c.remote
	unwanted := st.unwanted
	close(st.done)
	c.mu.Unlock()
	st.cancel()
	if conn != nil {
		st.release(ok)
	}
	if unwanted {
		s.Close()
	}
	<-c.turn
}

// again launches another stream for a start whose first one had bad luck: it got
// the end of an older dial, or a connection that was lost or retired just then
func (c *Client) again(st *start) bool {
	c.mu.Lock()
	unlucky := st.s.failure() == Error(stray)
	if !unlucky && !st.dialed && !st.lost {
		unlucky, st.lost = true, true
	}
	c.mu.Unlock()
	if !unlucky {
		return false
	}
	err := c.launch(st)
	if err != nil {
		c.mu.Lock()
		st.err = err
		c.mu.Unlock()
	}
	return err == nil
}

// CloseConnections is that of spectre.Client
func (c *Client) CloseConnections() {
	c.using.RLock()
	defer c.using.RUnlock()
	if c.engine != 0 {
		c.lib.engineCloseAll(c.engine)
	}
}

// Close is that of spectre.Client
func (c *Client) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		<-c.gone
		return nil
	}
	c.closed = true
	open := slices.Collect(maps.Keys(c.open))
	c.mu.Unlock()
	c.cancel()
	for _, s := range open {
		s.Close()
	}
	c.live.Wait()
	c.turn <- struct{}{} // the last start has ended, and there will be no other
	c.using.Lock()
	defer c.using.Unlock()
	c.lib.engineShutdown(c.engine)
	c.lib.engineDestroy(c.engine)
	clients.Delete(c.engine)
	c.engine = 0
	close(c.gone)
	return nil
}

// the headers of a request, sorted by name
func newHeaders(h http.Header) (*headerArray, error) {
	names := slices.Sorted(maps.Keys(h))
	all := make([]header, 0, len(names)+1)
	for _, name := range names {
		// the library takes some names with a - in front as options
		if strings.HasPrefix(name, "-") || strings.ContainsRune(name, 0) {
			return nil, fmt.Errorf("invalid header name %q", name)
		}
		value := strings.Join(h[name], ", ")
		if strings.ContainsRune(value, 0) {
			return nil, fmt.Errorf("invalid value of header %s", name)
		}
		all = append(all, header{cString(strings.ToLower(name)), cString(value)})
	}
	n := uintptr(len(all))
	return &headerArray{n, n, unsafe.SliceData(all)}, nil
}

func closed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}
