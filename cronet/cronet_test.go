package cronet

import (
	"math/rand/v2"
	"os"
	"testing"
	"time"

	"github.com/crossloom/spectre/internal/browsertest"
	"github.com/crossloom/spectre/pkg/spectre"
	"github.com/ebitengine/purego"
)

func TestBrowser(t *testing.T) {
	browsertest.Run(t, testLibrary(t), func(c spectre.Config) (spectre.Client, error) { return New(c) })
}

func TestLateSpare(t *testing.T) {
	path := testLibrary(t)
	l, err := load(path)
	if err != nil {
		t.Fatal(err)
	}
	dial := l.dial
	defer func() { l.dial = dial }()
	l.dial = purego.NewCallback(func(engine uintptr, addr *byte, port uint16) int {
		v, _ := clients.Load(engine)
		c := v.(*Client)
		c.mu.Lock()
		spare := c.start != nil && c.start.dialed
		c.mu.Unlock()
		if spare {
			time.Sleep(time.Duration(50+rand.IntN(600)) * time.Millisecond)
		}
		return connect(engine, addr, port)
	})
	browsertest.Spare(t, path, func(c spectre.Config) (spectre.Client, error) { return New(c) })
}

// SPECTRE_CRONET is for systems without a library to download
func testLibrary(t *testing.T) string {
	if path := os.Getenv("SPECTRE_CRONET"); path != "" {
		return path
	}
	path, err := Fetch(t.Context(), "")
	if err != nil {
		t.Fatal(err)
	}
	return path
}
