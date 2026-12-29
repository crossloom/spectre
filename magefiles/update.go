//go:build mage

package main

import (
	"bytes"
	"context"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/crossloom/spectre/internal/library"
)

const (
	pinFile  = "cronet/library.json"
	upstream = "SagerNet/cronet-go"
	branch   = "go"
)

// systems the go side can load a library on without cgo
var shared = map[string]string{
	"linux/386":     "libcronet.so",
	"linux/amd64":   "libcronet.so",
	"linux/arm":     "libcronet.so",
	"linux/arm64":   "libcronet.so",
	"linux/loong64": "libcronet.so",
	"linux/riscv64": "libcronet.so",
	"windows/amd64": "libcronet.dll",
	"windows/arm64": "libcronet.dll",
}

var static = map[string]string{
	"darwin/amd64": "libcronet.a",
	"darwin/arm64": "libcronet.a",
}

func readPin() (p library.Pin, err error) {
	b, err := os.ReadFile(pinFile)
	if err != nil {
		return p, err
	}
	return p, json.Unmarshal(b, &p)
}

// writes the newest libraries to library.json
func Update() error {
	old, err := readPin()
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	var commits []struct{ SHA string }
	if err := gh("commits?per_page=1&path=lib&sha="+branch, &commits); err != nil {
		return err
	}
	if len(commits) == 0 {
		return errors.New("no commit with libraries")
	}
	commit := commits[0].SHA
	if commit == old.Commit {
		return nil
	}
	var tree struct {
		Truncated bool
		Tree      []struct{ Path, SHA string }
	}
	if err := gh("git/trees/"+commit+"?recursive=1", &tree); err != nil {
		return err
	}
	if tree.Truncated {
		return errors.New("the list of files is not complete")
	}
	blobs := map[string]string{}
	for _, f := range tree.Tree {
		blobs[f.Path] = f.SHA
	}
	p := library.Pin{Commit: commit, Files: map[string]library.File{}, Static: map[string]library.File{}}
	if p.Version, err = version(commit); err != nil {
		return err
	}
	for _, set := range []struct {
		names map[string]string
		files map[string]library.File
	}{{shared, p.Files}, {static, p.Static}} {
		for target, name := range set.names {
			path := "lib/" + strings.Replace(target, "/", "_", 1) + "/" + name
			url := "https://raw.githubusercontent.com/" + upstream + "/" + commit + "/" + path
			sum, err := download(url, blobs[path])
			if err != nil {
				return err
			}
			set.files[target] = library.File{URL: url, SHA256: sum}
		}
	}
	b, err := json.MarshalIndent(p, "", "\t")
	if err != nil {
		return err
	}
	fmt.Printf("cronet %s %.12s -> %s %.12s\n", old.Version, old.Commit, p.Version, p.Commit)
	return os.WriteFile(pinFile, append(b, '\n'), 0o644)
}

// downloads everything in library.json and checks it
func Verify() error {
	p, err := readPin()
	if err != nil {
		return err
	}
	dir, err := os.MkdirTemp("", "spectre-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	for _, files := range []map[string]library.File{p.Files, p.Static} {
		for target, f := range files {
			if err := f.Download(context.Background(), filepath.Join(dir, "file")); err != nil {
				return fmt.Errorf("%s: %w", target, err)
			}
			fmt.Println(target, "ok")
		}
	}
	return nil
}

func version(commit string) (string, error) {
	var file struct{ Content []byte }
	if err := gh("contents/lib/linux_amd64/libcronet_cgo.go?ref="+commit, &file); err != nil {
		return "", err
	}
	m := regexp.MustCompile(`Version = "([\d.]+)"`).FindSubmatch(file.Content)
	if m == nil {
		return "", errors.New("no version next to the library")
	}
	return string(m[1]), nil
}

// the sha256 of a file that has the git hash of the tree
func download(url, blob string) (string, error) {
	res, err := http.Get(url)
	if err != nil {
		return "", err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return "", fmt.Errorf("%s: %s", url, res.Status)
	}
	b, err := io.ReadAll(res.Body)
	if err != nil {
		return "", err
	}
	h := sha1.New()
	fmt.Fprintf(h, "blob %d\x00", len(b))
	h.Write(b)
	if got := hex.EncodeToString(h.Sum(nil)); got != blob {
		return "", fmt.Errorf("%s has the git hash %s instead of %q", url, got, blob)
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:]), nil
}

func gh(path string, into any) error {
	cmd := exec.Command("gh", "api", "repos/"+upstream+"/"+path)
	cmd.Stderr = os.Stderr
	b, err := cmd.Output()
	if err != nil {
		return fmt.Errorf("gh api %s: %w", path, err)
	}
	return json.NewDecoder(bytes.NewReader(b)).Decode(into)
}
