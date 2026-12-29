// package library downloads the library of a browser once and keeps it
package library

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"runtime"
)

// library.json of a browser package, written by go tool mage update
type Pin struct {
	Version string          `json:"version"`
	Commit  string          `json:"commit"`
	Files   map[string]File `json:"files"` // by goos/goarch
	// for systems without a ready library, which is linked from this
	Static map[string]File `json:"static,omitempty"`
}

type File struct {
	URL    string `json:"url"`
	SHA256 string `json:"sha256"`
}

func Parse(b []byte) (p Pin) {
	if err := json.Unmarshal(b, &p); err != nil {
		panic(err)
	}
	return p
}

// Fetch returns the path of the library for this system, downloaded into dir if
// it is not there. an empty dir is /var/cache/spectre for root and the user
// cache directory for others
func (p *Pin) Fetch(ctx context.Context, dir string) (string, error) {
	target := runtime.GOOS + "/" + runtime.GOARCH
	from, ok := p.Files[target]
	if !ok {
		return "", fmt.Errorf("there is no library for %s", target)
	}
	switch {
	case dir != "":
	case os.Geteuid() == 0:
		dir = "/var/cache/spectre"
	default:
		base, err := os.UserCacheDir()
		if err != nil {
			return "", err
		}
		dir = filepath.Join(base, "spectre")
	}
	ext := path.Ext(from.URL)
	name := path.Base(from.URL)
	name = fmt.Sprintf("%s-%s-%.12s%s", name[:len(name)-len(ext)], p.Version, from.SHA256, ext)
	file, err := filepath.Abs(filepath.Join(dir, name))
	if err != nil {
		return "", err
	}
	if _, err := os.Stat(file); err == nil {
		return file, nil
	}
	return file, from.Download(ctx, file)
}

// Download writes the file to a path, where it appears only when it is complete
// and checked
func (f File) Download(ctx context.Context, to string) error {
	dir := filepath.Dir(to)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, f.URL, nil)
	if err != nil {
		return err
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("%s: %s", f.URL, res.Status)
	}
	tmp, err := os.CreateTemp(dir, ".download-")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	defer tmp.Close()
	sum := sha256.New()
	if _, err := io.Copy(io.MultiWriter(tmp, sum), res.Body); err != nil {
		return err
	}
	if got := hex.EncodeToString(sum.Sum(nil)); got != f.SHA256 {
		return fmt.Errorf("%s has sha256 %s instead of %s", f.URL, got, f.SHA256)
	}
	if err := errors.Join(tmp.Chmod(0o644), tmp.Sync(), tmp.Close()); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), to)
}
