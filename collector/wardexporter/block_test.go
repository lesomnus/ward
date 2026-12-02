package wardexporter

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

// A Collector image built FROM scratch has no /tmp. Loading the block must not
// need one, or a Collector with a ward block does not start there:
//
//	exporters::ward: open /tmp/ward-2786558046.yaml: no such file or directory
func TestLoadWritesNowhere(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("memory files are Linux's; elsewhere the block goes to a temporary file")
	}
	gone := filepath.Join(t.TempDir(), "gone")
	t.Setenv("TMPDIR", gone)
	if _, err := os.Stat(gone); !os.IsNotExist(err) {
		t.Fatalf("%s is there", gone)
	}

	c, _ := config(t)
	if err := c.Validate(); err != nil {
		t.Fatalf("with no temporary directory: %v", err)
	}
}

// What the loader read is gone once it has read it.
func TestBlockFileIsReleased(t *testing.T) {
	path, release, err := blockFile([]byte("a: 1\n"))
	if err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(path)
	if err != nil || string(b) != "a: 1\n" {
		t.Fatalf("read %q: %v", b, err)
	}
	release()
	if _, err := os.ReadFile(path); err == nil {
		t.Errorf("%s still reads after release", path)
	}
}
