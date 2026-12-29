package spectre_test

import (
	"context"
	"io"
	"net"
	"net/http"
	"os"

	"github.com/crossloom/spectre/cronet"
	"github.com/crossloom/spectre/pkg/spectre"
)

// the one in the readme
func Example() {
	run := func(ctx context.Context) error {
		lib, err := cronet.Fetch(ctx, "")
		if err != nil {
			return err
		}
		client, err := cronet.New(spectre.Config{
			Library:      lib,
			URL:          "https://example.com/api/stream",
			Dial:         new(net.Dialer).DialContext,
			UserAgent:    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/154.0.0.0 Safari/537.36",
			StreamWindow: 6 << 20,
			ConnWindow:   15 << 20,
		})
		if err != nil {
			return err
		}
		defer client.Close()
		stream, err := client.Open(ctx, http.Header{"Content-Type": {"application/octet-stream"}})
		if err != nil {
			return err
		}
		defer stream.Close()
		go io.Copy(stream, os.Stdin)
		_, err = io.Copy(os.Stdout, stream)
		return err
	}
	_ = run
}
