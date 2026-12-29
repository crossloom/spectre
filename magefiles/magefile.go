//go:build mage

package main

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path"
	"path/filepath"

	"github.com/crossloom/spectre/cronet"
)

var Default = Test

// of macos, used by the static library
var frameworks = []string{
	"AppKit", "ApplicationServices", "CFNetwork", "CoreFoundation", "CoreGraphics", "CoreServices", "CoreText",
	"CryptoTokenKit", "Foundation", "IOKit", "LocalAuthentication", "Network", "OpenDirectory", "Security",
	"SystemConfiguration", "UniformTypeIdentifiers",
}

// real traffic through the library, which is downloaded if it is not there
func Test() error { return run("go", "test", "./...") }

// downloads the library for this system into bin/
func Library() error {
	from, err := cronet.Fetch(context.Background(), "")
	if err != nil {
		return err
	}
	b, err := os.ReadFile(from)
	if err != nil {
		return err
	}
	to := filepath.Join("bin", "libcronet"+filepath.Ext(from))
	fmt.Println(to, cronet.Version())
	if err := os.MkdirAll("bin", 0o755); err != nil {
		return err
	}
	return os.WriteFile(to, b, 0o644)
}

// links bin/libcronet.dylib from the static library, on macos with xcode's
// command line tools
func Dylib() error {
	pin, err := readPin()
	if err != nil {
		return err
	}
	out, err := exec.Command("go", "env", "GOARCH").Output()
	if err != nil {
		return err
	}
	arch := string(out[:len(out)-1])
	from, ok := pin.Static["darwin/"+arch]
	if !ok {
		return fmt.Errorf("there is no static library for darwin/%s", arch)
	}
	archive := filepath.Join("bin", arch+"-"+path.Base(from.URL))
	if err := from.Download(context.Background(), archive); err != nil {
		return err
	}
	clang := map[string]string{"amd64": "x86_64", "arm64": "arm64"}[arch]
	args := []string{"-dynamiclib", "-arch", clang, "-mmacosx-version-min=13.0", "-o", "bin/libcronet.dylib",
		"-Wl,-force_load," + archive, "-Wl,-dead_strip", "-Wl,-exported_symbol,_Cronet_*", "-Wl,-exported_symbol,_bidirectional_stream_*",
		"-lc++", "-lresolv", "-lbsm", "-lpmenergy", "-lpmsample"}
	for _, f := range frameworks {
		args = append(args, "-framework", f)
	}
	return run("clang", args...)
}

func run(name string, args ...string) error {
	cmd := exec.Command(name, args...)
	cmd.Env = append(os.Environ(), "CGO_ENABLED=0")
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	return cmd.Run()
}
