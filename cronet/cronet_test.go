package cronet

import (
	"os"
	"testing"

	"github.com/crossloom/spectre/internal/browsertest"
	"github.com/crossloom/spectre/pkg/spectre"
)

func TestBrowser(t *testing.T) {
	browsertest.Run(t, testLibrary(t), func(c spectre.Config) (spectre.Client, error) { return New(c) })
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
