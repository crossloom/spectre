package browsertest

import (
	"bytes"
	"net"
	"net/http"
	"os"
	"runtime"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/crossloom/maquiladora/nginx"
	"github.com/crossloom/maquiladora/pkg/maquiladora"
)

var fronts = []front{goServer}

func init() {
	if runtime.GOARCH == "amd64" || runtime.GOARCH == "arm64" { // of maquiladora
		fronts = append(fronts, front{"nginx", startNginx})
	}
}

func startNginx(t *testing.T, e *env, backend http.Handler) string {
	ln, err := maquiladora.Listen(e.path("x.sock"), "")
	if err != nil {
		t.Fatal(err)
	}
	var p http.Protocols
	p.SetUnencryptedHTTP2(true)
	s := &http.Server{Handler: backend, Protocols: &p}
	go s.Serve(ln)
	t.Cleanup(func() { s.Close() })

	if err := os.Mkdir(e.path("www"), 0o755); err != nil {
		t.Fatal(err)
	}
	addr := "127.0.0.1:" + freePort()
	conf, err := nginx.Config(maquiladora.Site{
		Listen: addr, Cert: e.path("cert.pem"), Key: e.path("key.pem"), Root: e.path("www"),
		Routes: []maquiladora.Route{{Path: "/s/", Socket: e.path("x.sock"), Proto: maquiladora.H2C}},
	})
	if err != nil {
		t.Fatal(err)
	}
	var log bytes.Buffer
	srv, err := (&maquiladora.Runner{Log: &log}).Start(t.Context(), conf)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		srv.Close()
		if t.Failed() {
			t.Logf("output of nginx:\n%s", log.String())
		}
	})
	return addr
}

var lastPort atomic.Int32

// below the range the system takes ports for connections from
func freePort() string {
	for {
		port := strconv.Itoa(10000 + (os.Getpid()*50+int(lastPort.Add(1)))%20000)
		if inUse(port) {
			continue
		}
		return port
	}
}

func inUse(port string) bool {
	c, err := net.Dial("tcp", "127.0.0.1:"+port)
	if err != nil {
		return false
	}
	c.Close()
	return true
}
