package cronet

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"slices"
	"testing"
	"time"

	"github.com/crossloom/spectre/pkg/spectre"
)

// the ClientHello of chrome, by what tells it from others
func TestHello(t *testing.T) {
	first, second := capture(t), capture(t)
	for _, h := range []*hello{first, second} {
		t.Log(h)
		if !slices.Equal(h.alpn, []string{"h2", "http/1.1"}) || h.name != "spectre.example" {
			t.Errorf("alpn %q, name %q", h.alpn, h.name)
		}
		const (
			compressCertificate = 0x001b
			applicationSettings = 0x44cd
			encryptedHello      = 0xfe0d
			mlkem               = 0x11ec // x25519mlkem768
		)
		for _, id := range []uint16{compressCertificate, applicationSettings, encryptedHello} {
			if !slices.Contains(h.extensions, id) {
				t.Errorf("no extension %04x", id)
			}
		}
		if !grease(h.ciphers[0]) || !grease(h.extensions[0]) || !grease(h.groups[0]) || !slices.Contains(h.shares, mlkem) {
			t.Error("no grease or no post-quantum key")
		}
	}
	if slices.Equal(first.extensions, second.extensions) {
		t.Error("the extensions have the same order twice")
	}
	if !slices.Equal(first.ciphers[1:], second.ciphers[1:]) {
		t.Error("the ciphers differ")
	}
}

func grease(v uint16) bool { return v&0x0f0f == 0x0a0a && v>>8 == v&0xff }

type hello struct {
	size                                int
	name                                string
	alpn                                []string
	ciphers, extensions, groups, shares []uint16
}

func (h *hello) String() string {
	return fmt.Sprintf("%d bytes, ciphers %04x, extensions %04x, groups %04x, key shares %04x", h.size, h.ciphers, h.extensions, h.groups, h.shares)
}

// capture makes a client say hello to nobody
func capture(t *testing.T) *hello {
	path := testLibrary(t)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	c, err := New(spectre.Config{
		Library: path, URL: "https://spectre.example/", UserAgent: "test", StreamWindow: 6 << 20, ConnWindow: 15 << 20,
		Dial: func(ctx context.Context, network, _ string) (net.Conn, error) {
			return new(net.Dialer).DialContext(ctx, network, l.Addr().String())
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	go c.Open(t.Context(), nil)
	conn, err := l.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	conn.SetReadDeadline(time.Now().Add(10 * time.Second))
	record := make([]byte, 5)
	if _, err := io.ReadFull(conn, record); err != nil {
		t.Fatal(err)
	}
	b := make([]byte, binary.BigEndian.Uint16(record[3:]))
	if _, err := io.ReadFull(conn, b); err != nil {
		t.Fatal(err)
	}
	return parse(b)
}

// a string of bytes with a length of n bytes in front
func vector(b *[]byte, n int) []byte {
	size := 0
	for _, c := range (*b)[:n] {
		size = size<<8 | int(c)
	}
	v := (*b)[n : n+size]
	*b = (*b)[n+size:]
	return v
}

func numbers(b []byte) (n []uint16) {
	for ; len(b) >= 2; b = b[2:] {
		n = append(n, binary.BigEndian.Uint16(b))
	}
	return n
}

func parse(b []byte) *hello {
	h := &hello{size: len(b)}
	b = b[4+2+32:] // type, length, version, random
	vector(&b, 1)  // session
	h.ciphers = numbers(vector(&b, 2))
	vector(&b, 1) // compression
	for all := vector(&b, 2); len(all) > 0; {
		id := binary.BigEndian.Uint16(all)
		all = all[2:]
		body := vector(&all, 2)
		h.extensions = append(h.extensions, id)
		switch id {
		case 0: // server_name
			list := vector(&body, 2)[1:]
			h.name = string(vector(&list, 2))
		case 10: // supported_groups
			h.groups = numbers(vector(&body, 2))
		case 16: // alpn
			for list := vector(&body, 2); len(list) > 0; {
				h.alpn = append(h.alpn, string(vector(&list, 1)))
			}
		case 51: // key_share
			for list := vector(&body, 2); len(list) > 0; {
				h.shares = append(h.shares, binary.BigEndian.Uint16(list))
				list = list[2:]
				vector(&list, 2)
			}
		}
	}
	return h
}
