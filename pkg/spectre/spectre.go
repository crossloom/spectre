// package spectre opens streams to a server through the network code of a real
// browser, for the client side of crossloom transports. the package of a
// browser makes the Client
package spectre

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"net/url"
)

// a client of one url. it has one tls connection, made by the first Open and
// again by the next Open after it is lost
type Client interface {
	// Open starts a stream: a post whose request body is what is written and
	// whose response body is what is read. it returns when the request is on
	// its way, before the response, and does not try again after an error.
	// while there is no connection one Open makes it and the others wait. ctx
	// limits only Open
	Open(ctx context.Context, header http.Header) (Stream, error)
	// Do is Open for any other request
	Do(ctx context.Context, r Request) (Stream, error)
	// CloseConnections ends the connection and its streams. the client can
	// still be used
	CloseConnections()
	// Close ends everything and waits until it is gone
	Close() error
}

// Request is one to the host of the url
type Request struct {
	Method string
	// with the query, instead of that of the url
	Path   string
	Header http.Header
	// the request ends with its header
	NoBody bool
}

// Read returns io.EOF when the server has ended the response. Close resets a
// stream that is not finished in both directions. the addresses are those of
// the connection
type Stream interface {
	net.Conn
	// CloseWrite ends the request body
	CloseWrite() error
	// Response waits for the response headers, up to the read deadline. any
	// status but 200 is a StatusError, here and in Read and Write
	Response() (http.Header, error)
}

// the server did not take the stream, as when it retires the connection. nothing
// of it was processed, so it can be opened again. errors of streams match it with
// errors.Is
var ErrRefused = errors.New("spectre: the server refused the stream")

// the server did not answer 200
type StatusError struct {
	Status int
	Header http.Header
}

func (e *StatusError) Error() string {
	return fmt.Sprintf("spectre: the server answered %d", e.Status)
}

// what a client is made from. everything but RootCAs is required
type Config struct {
	// file of the browser's library, Fetch of its package gets one
	Library string
	// https url the streams are posted to
	URL string
	// makes the tcp connection. addr is the host and port of URL, with a name
	// not resolved by anyone before. ctx ends with the last Open that waits
	// for it
	Dial func(ctx context.Context, network, addr string) (net.Conn, error)
	// pem certificates to trust instead of the browser's own
	RootCAs []byte
	// user-agent header, unless a stream has one
	UserAgent string
	// http/2 flow control: bytes the server may send before they are read,
	// on one stream and on the connection. 65535 to 2^31-1
	StreamWindow, ConnWindow int
}

// a Config after its checks, for the browser packages
type Checked struct {
	Config
	Host string // of URL, with its port if it has one
	Addr string // host:port of URL
}

const minWindow = 1<<16 - 1 // what a connection starts with, it cannot shrink

// Check is for the browser packages: it finds the mistakes that do not depend
// on the browser
func (c Config) Check() (*Checked, error) {
	u, err := url.Parse(c.URL)
	switch {
	case c.Library == "":
		return nil, errors.New("library is required")
	case c.URL == "":
		return nil, errors.New("url is required")
	case err != nil:
		return nil, err
	case u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.Fragment != "":
		return nil, fmt.Errorf("url: %q must be https://host/path", c.URL)
	case c.Dial == nil:
		return nil, errors.New("dial is required")
	case c.UserAgent == "":
		return nil, errors.New("user agent is required")
	}
	for _, w := range []struct {
		what string
		size int
	}{{"stream window", c.StreamWindow}, {"conn window", c.ConnWindow}} {
		if w.size < minWindow || w.size > math.MaxInt32 {
			return nil, fmt.Errorf("%s: %d is not between %d and %d", w.what, w.size, minWindow, math.MaxInt32)
		}
	}
	port := u.Port()
	if port == "" {
		port = "443"
	}
	return &Checked{Config: c, Host: u.Host, Addr: net.JoinHostPort(u.Hostname(), port)}, nil
}
